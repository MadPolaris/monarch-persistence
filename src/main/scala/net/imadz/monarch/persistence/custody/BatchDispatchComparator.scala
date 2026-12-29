package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._

/** Immutable dispatch candidate evaluated by the pure stateless `BatchDispatchComparator` SPI. */
final case class BatchDispatchCandidate(
    processBatchId: ProcessBatchId,
    itemCount: Long,
    priorityTier: Long,
    deadlineMillis: Option[Long],
    contextAffinity: Boolean,
    registeredAtMillis: Long
)

/** Pure, stateless, deterministic sorting SPI shared identically by `EquipmentManager.PullBatch` and `CustodyPool`
  * delivery (`DEC-W2B4-PURE-DISPATCH-COMPARATOR`).
  *
  * Strict total ordering over valid candidates at injected `nowMillis` (zero `System.currentTimeMillis()` calls):
  *   1. Static priority tier (`priorityTier`, higher wins)
  *   2. Clock-derived deadline urgency (`deadlineMillis` present beats absent; smaller `deadlineMillis - nowMillis`
  *      wins)
  *   3. Equipment context affinity (`contextAffinity == true` beats `false`)
  *   4. Clock-derived wait FIFO (smaller `registeredAtMillis` = longer wait wins)
  *   5. Canonical ID tie-breaker (lexicographically smaller `processBatchId.value` wins)
  */
object BatchDispatchComparator {

  def compare(
      lhs: BatchDispatchCandidate,
      rhs: BatchDispatchCandidate,
      nowMillis: Long
  ): Either[RejectCode, DispatchComparisonOutcome] =
    validateAll(Vector(lhs, rhs), nowMillis).map(_ => compareValidated(lhs, rhs))

  def sortCandidates(
      candidates: Vector[BatchDispatchCandidate],
      nowMillis: Long
  ): Either[RejectCode, Vector[BatchDispatchCandidate]] =
    validateAll(candidates, nowMillis).map { _ =>
      candidates.sortWith((a, b) => compareValidated(a, b) == DispatchComparisonOutcome.LhsFirst)
    }

  private def validateAll(candidates: Vector[BatchDispatchCandidate], nowMillis: Long): Either[RejectCode, Unit] =
    for {
      _ <- checkAll(candidates, isValidBatch, CustodyPoolRejectCodes.ComparatorInvalidBatch)
      _ <- checkAll(candidates, _.priorityTier >= 0L, CustodyPoolRejectCodes.ComparatorInvalidPriority)
      _ <- validateTimestampsAndDeadlines(candidates, nowMillis)
    } yield ()

  private def isValidBatch(c: BatchDispatchCandidate): Boolean =
    c.processBatchId.value.trim.nonEmpty && c.itemCount >= 1L

  private def validateTimestampsAndDeadlines(
      candidates: Vector[BatchDispatchCandidate],
      nowMillis: Long
  ): Either[RejectCode, Unit] =
    if (nowMillis < 0L) Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidTimestamp))
    else {
      for {
        _ <- checkAll(candidates, _.registeredAtMillis >= 0L, CustodyPoolRejectCodes.ComparatorInvalidTimestamp)
        _ <- checkAll(candidates, c => nowMillis >= c.registeredAtMillis, CustodyPoolRejectCodes.ComparatorClockSkew)
        _ <- checkAll(candidates, hasValidDeadline, CustodyPoolRejectCodes.ComparatorInvalidTimestamp)
      } yield ()
    }

  private def checkAll(
      candidates: Vector[BatchDispatchCandidate],
      predicate: BatchDispatchCandidate => Boolean,
      code: String
  ): Either[RejectCode, Unit] =
    if (candidates.forall(predicate)) Right(())
    else Left(CoreRejectCodes.harmless(code))

  private def hasValidDeadline(c: BatchDispatchCandidate): Boolean =
    c.deadlineMillis match {
      case Some(d) => d >= 0L
      case None => true
    }

  private def compareValidated(
      lhs: BatchDispatchCandidate,
      rhs: BatchDispatchCandidate
  ): DispatchComparisonOutcome =
    comparePriority(lhs, rhs)
      .orElse(compareDeadline(lhs, rhs))
      .orElse(compareAffinity(lhs, rhs))
      .orElse(compareWaitFifo(lhs, rhs))
      .getOrElse(compareCanonicalId(lhs, rhs))

  private def comparePriority(
      lhs: BatchDispatchCandidate,
      rhs: BatchDispatchCandidate
  ): Option[DispatchComparisonOutcome] =
    if (lhs.priorityTier > rhs.priorityTier) Some(DispatchComparisonOutcome.LhsFirst)
    else if (rhs.priorityTier > lhs.priorityTier) Some(DispatchComparisonOutcome.RhsFirst)
    else None

  private def compareDeadline(
      lhs: BatchDispatchCandidate,
      rhs: BatchDispatchCandidate
  ): Option[DispatchComparisonOutcome] =
    (lhs.deadlineMillis, rhs.deadlineMillis) match {
      case (Some(_), None) => Some(DispatchComparisonOutcome.LhsFirst)
      case (None, Some(_)) => Some(DispatchComparisonOutcome.RhsFirst)
      case (Some(l), Some(r)) if l < r => Some(DispatchComparisonOutcome.LhsFirst)
      case (Some(l), Some(r)) if r < l => Some(DispatchComparisonOutcome.RhsFirst)
      case _ => None
    }

  private def compareAffinity(
      lhs: BatchDispatchCandidate,
      rhs: BatchDispatchCandidate
  ): Option[DispatchComparisonOutcome] =
    if (lhs.contextAffinity && !rhs.contextAffinity) Some(DispatchComparisonOutcome.LhsFirst)
    else if (rhs.contextAffinity && !lhs.contextAffinity) Some(DispatchComparisonOutcome.RhsFirst)
    else None

  private def compareWaitFifo(
      lhs: BatchDispatchCandidate,
      rhs: BatchDispatchCandidate
  ): Option[DispatchComparisonOutcome] =
    if (lhs.registeredAtMillis < rhs.registeredAtMillis) Some(DispatchComparisonOutcome.LhsFirst)
    else if (rhs.registeredAtMillis < lhs.registeredAtMillis) Some(DispatchComparisonOutcome.RhsFirst)
    else None

  private def compareCanonicalId(
      lhs: BatchDispatchCandidate,
      rhs: BatchDispatchCandidate
  ): DispatchComparisonOutcome = {
    val cmp = lhs.processBatchId.value.compareTo(rhs.processBatchId.value)
    if (cmp < 0) DispatchComparisonOutcome.LhsFirst
    else if (cmp > 0) DispatchComparisonOutcome.RhsFirst
    else DispatchComparisonOutcome.Equal
  }
}

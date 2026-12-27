package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._

/** Test-only single-slot polling harness for unit-testing `ReadSideFold` + `InvariantValidator` + `ReadSideStoreSpi`
  * replay transitions without spinning up a full Akka Projection stream. Production event ingestion runs exclusively
  * through `MonarchJdbcProjection.exactlyOnce` (`R-23` / `R-24`).
  */
private[readside] final class ReadSideProjectionRunner(
    store: ReadSideStoreSpi,
    source: JournalEnvelopeSource,
    settings: ReadSideProjectionSettings,
    configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty
) {

  def recover(): Either[RejectCode, ReadSideProjectionState] =
    for {
      loaded <- store.loadState()
      headSeq <- source.headGlobalSeq()
      hasLag = headSeq > loaded.lastGlobalSeq
      recovered <- extractState(ReadSideFold.onRecoveryCompleted(loaded, journalHasLag = hasLag))
      _ <- store.saveState(recovered)
    } yield recovered

  def catchUpOnce(nowMillis: Long): Either[RejectCode, ReadSideProjectionState] =
    for {
      current <- store.loadState()
      result <- catchUpFromState(current, nowMillis)
    } yield result

  def executeSingleSlotRebuild(
      operatorId: String,
      reason: String,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] =
    for {
      previous <- store.loadState()
      started <- store.beginRebuild(operatorId, reason)
      completed <- replayAllSingleSlot(started, previous.areas, nowMillis) match {
        case Left(err) =>
          val _ = store.saveState(previous)
          Left(err)
        case Right(replayed) =>
          replayed.lifecycle match {
            case ProjectionLifecycle.Halted(_) =>
              val _ = store.saveState(replayed)
              Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionReplayVerificationFailed))
            case _ =>
              for {
                _ <- store.saveState(replayed)
                spiVerified <- store.verifyRebuildState()
                replayHealthy = spiVerified && InvariantValidator.findFirstBreach(replayed).isEmpty
                done <- store.completeRebuild(replayHealthy)
              } yield done
          }
      }
    } yield completed

  def pruneExpiredTimeline(nowMillis: Long): Either[RejectCode, Int] = {
    val cutoff = nowMillis - settings.timelineRetentionMillis
    store.pruneTimelineOlderThan(cutoff)
  }

  private def catchUpFromState(
      current: ReadSideProjectionState,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] =
    current.lifecycle match {
      case ProjectionLifecycle.Halted(_) =>
        Right(current)
      case ProjectionLifecycle.Running | ProjectionLifecycle.Rebuilding(_, _, _) =>
        val seededCurrent = applyConfiguredAreaCapacities(current, nowMillis)
        for {
          headSeq <- source.headGlobalSeq()
          batch <- source.pollAfter(seededCurrent.lastGlobalSeq, settings.batchCommitSize)
          folded <- foldBatch(seededCurrent, batch, headSeq, nowMillis)
          next =
            if (!folded.lifecycle.isInstanceOf[ProjectionLifecycle.Halted] && batch.isEmpty) {
              val cursor =
                if (headSeq <= folded.lastGlobalSeq) JournalCursorStatus.CaughtUp
                else JournalCursorStatus.Lagging
              folded.copy(journalCursor = cursor)
            } else {
              folded
            }
          _ <- store.saveState(next)
        } yield next
    }

  private def foldBatch(
      initial: ReadSideProjectionState,
      batch: Vector[ProjectionEnvelope],
      headSeq: Long,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] =
    batch.foldLeft[Either[RejectCode, ReadSideProjectionState]](Right(initial)) { (accEither, env) =>
      accEither.flatMap { st =>
        st.lifecycle match {
          case ProjectionLifecycle.Running | ProjectionLifecycle.Rebuilding(_, _, _) =>
            val morePending = env.globalSeq < headSeq
            ReadSideFold.ingestEnvelope(st, env, IngestEnvelopeContext(moreJournalPending = morePending)) match {
              case ProjectionOutcome.Rejected(code) => Left(code)
              case ProjectionOutcome.SucceededEmpty(folded) =>
                validateAfterFold(folded, nowMillis)
              case ProjectionOutcome.Transitioned(_, _, folded) =>
                validateAfterFold(folded, nowMillis)
            }
          case ProjectionLifecycle.Halted(_) =>
            Right(st)
        }
      }
    }

  private def validateAfterFold(
      folded: ReadSideProjectionState,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] =
    folded.lifecycle match {
      case ProjectionLifecycle.Running | ProjectionLifecycle.Rebuilding(_, _, _) =>
        extractState(InvariantValidator.validate(folded, InvariantCheckWitness.Clean, nowMillis))
      case ProjectionLifecycle.Halted(_) =>
        Right(folded)
    }

  private def replayAllSingleSlot(
      started: ReadSideProjectionState,
      previousAreas: Map[AreaId, EquipmentAreaView],
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] = {
    @annotation.tailrec
    def loop(acc: ReadSideProjectionState): Either[RejectCode, ReadSideProjectionState] =
      source.headGlobalSeq() match {
        case Left(err) => Left(err)
        case Right(headSeq) if acc.lastGlobalSeq >= headSeq =>
          Right(acc.copy(journalCursor = JournalCursorStatus.CaughtUp))
        case Right(headSeq) =>
          replaySingleBatch(acc, headSeq, nowMillis) match {
            case Left(err) => Left(err)
            case Right(next) if !next.lifecycle.isInstanceOf[ProjectionLifecycle.Halted] =>
              loop(next)
            case Right(halted) =>
              Right(halted)
          }
      }

    val initialReplay = seedInitialAreas(started, previousAreas, nowMillis)
    loop(initialReplay)
  }

  private def seedInitialAreas(
      base: ReadSideProjectionState,
      previousAreas: Map[AreaId, EquipmentAreaView],
      nowMillis: Long
  ): ReadSideProjectionState = {
    val preservedAreas = previousAreas.collect {
      case (areaId, prev) if prev.maxItems > 0L && prev.maxBytes > 0L =>
        areaId -> EquipmentAreaView(
          areaId = areaId,
          maxItems = prev.maxItems,
          maxBytes = prev.maxBytes,
          maxBatchItems = prev.maxBatchItems,
          maxConcurrentBatches = prev.maxConcurrentBatches,
          allocatedItems = 0L,
          queuedItems = 0L,
          inFlightItems = 0L,
          usedBytes = 0L,
          queuedBatches = Vector.empty,
          units = Vector.empty,
          updatedAtMillis = nowMillis,
          lastGlobalSeq = 0L
        )
    }
    applyConfiguredAreaCapacities(base.copy(areas = preservedAreas), nowMillis)
  }

  private def applyConfiguredAreaCapacities(
      state: ReadSideProjectionState,
      nowMillis: Long
  ): ReadSideProjectionState =
    configuredAreaCapacities.foldLeft(state) { case (acc, (areaId, cap)) =>
      ReadSideFold.seedAreaCapacity(acc, areaId, cap, nowMillis)
    }

  private def replaySingleBatch(
      acc: ReadSideProjectionState,
      headSeq: Long,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] =
    source.pollAfter(acc.lastGlobalSeq, settings.batchCommitSize).flatMap { batch =>
      if (batch.isEmpty) {
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionReplayVerificationFailed))
      } else {
        foldBatch(acc, batch, headSeq, nowMillis).flatMap { next =>
          if (!next.lifecycle.isInstanceOf[ProjectionLifecycle.Halted] && next.lastGlobalSeq <= acc.lastGlobalSeq) {
            Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionReplayVerificationFailed))
          } else {
            Right(next)
          }
        }
      }
    }

  private def extractState(outcome: ProjectionOutcome): Either[RejectCode, ReadSideProjectionState] = outcome match {
    case ProjectionOutcome.SucceededEmpty(next) => Right(next)
    case ProjectionOutcome.Transitioned(_, _, next) => Right(next)
    case ProjectionOutcome.Rejected(code) => Left(code)
  }
}

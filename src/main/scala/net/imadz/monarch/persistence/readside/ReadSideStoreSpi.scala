package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._

/** Pluggable Read-Side Store SPI (default `JdbcReadSideStore` over H2 PostgreSQL-mode / PostgreSQL via HikariCP,
  * transactional with `akka-projection-jdbc` `exactlyOnce`, `R-23`).
  */
trait ReadSideStoreSpi extends AutoCloseable {
  def activeSlot: BlueGreenSlot

  def dialect: JdbcSqlDialect

  def loadState(): Either[RejectCode, ReadSideProjectionState]

  def saveState(state: ReadSideProjectionState): Either[RejectCode, Unit]

  def getWorkOrder(workOrderId: WorkOrderId): Either[RejectCode, Option[WorkOrderView]]

  def listWorkOrders(limit: Int, offset: Int): Either[RejectCode, Vector[WorkOrderView]]

  def getLot(originalLotId: OriginalLotId): Either[RejectCode, Option[LotView]]

  def listLotsByWorkOrder(workOrderId: WorkOrderId, limit: Int, offset: Int): Either[RejectCode, Vector[LotView]]

  def getControlPlane(): Either[RejectCode, ControlPlaneView]

  def getEquipmentArea(areaId: AreaId): Either[RejectCode, Option[EquipmentAreaView]]

  def listEquipmentAreas(): Either[RejectCode, Vector[EquipmentAreaView]]

  def queryTimelineByCorrelation(
      correlationId: String,
      fromSeq: Long,
      limit: Int
  ): Either[RejectCode, Vector[TimelineView]]

  def queryTimelineByAggregate(aggregateId: String, fromSeq: Long, limit: Int): Either[RejectCode, Vector[TimelineView]]

  def pruneTimelineOlderThan(cutoffMillis: Long): Either[RejectCode, Int]

  def listViolations(limit: Int, offset: Int): Either[RejectCode, Vector[InvariantViolationView]]

  def listBranchesByLot(
      originalLotId: OriginalLotId,
      limit: Int,
      offset: Int
  ): Either[RejectCode, (Vector[SplitMergeEdge], Vector[BranchView])]

  def prepareShadowSlot(): Either[RejectCode, BlueGreenSlot]

  def writeShadowState(state: ReadSideProjectionState): Either[RejectCode, Unit]

  def verifyShadowSlot(): Either[RejectCode, Boolean]

  def commitBlueGreenSwap(): Either[RejectCode, BlueGreenSlot]

  def discardShadowSlot(): Either[RejectCode, Unit]
}

/** End-to-end projection runner wiring
  * `JournalEnvelopeSource -> ReadSideFold -> InvariantValidator -> ReadSideStoreSpi`.
  */
final class ReadSideProjectionRunner(
    store: ReadSideStoreSpi,
    source: JournalEnvelopeSource,
    settings: ReadSideProjectionSettings,
    configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty
) {

  /** Recovers persisted watermark & read tables, discards any incomplete shadow DB, and checks journal lag. */
  def recover(): Either[RejectCode, ReadSideProjectionState] =
    for {
      loaded <- store.loadState()
      _ <- discardShadowIfRebuilding(loaded.lifecycle)
      headSeq <- source.headGlobalSeq()
      hasLag = headSeq > loaded.lastGlobalSeq
      recovered <- extractState(ReadSideFold.onRecoveryCompleted(loaded, journalHasLag = hasLag))
      _ <- store.saveState(recovered)
    } yield recovered

  /** Polls and folds up to `settings.batchCommitSize` envelopes, validating I-1..I-10 after every envelope. */
  def catchUpOnce(nowMillis: Long): Either[RejectCode, ReadSideProjectionState] =
    for {
      current <- store.loadState()
      result <- catchUpFromState(current, nowMillis)
    } yield result

  /** Executes an audited blue-green rebuild from seq 0 into the shadow slot, verifies invariants, and atomically swaps.
    * On any pre-swap failure, discards the shadow DB and restores the active slot out of `Rebuilding` so the runner is
    * never wedged.
    */
  def executeFullBlueGreenRebuild(
      operatorId: String,
      reason: String,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] =
    for {
      current <- store.loadState()
      started <- extractState(ReadSideFold.rebuildBlueGreen(current, RebuildBlueGreenAction.Start(operatorId, reason)))
      _ <- store.saveState(started)
      finalState <- runShadowReplayAndSwap(current, started, nowMillis)
    } yield finalState

  private def runShadowReplayAndSwap(
      previous: ReadSideProjectionState,
      started: ReadSideProjectionState,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] = {
    val attempt: Either[RejectCode, ReadSideProjectionState] = for {
      _ <- store.prepareShadowSlot()
      replayed <- replayAllIntoShadow(started.activeSlot.opposite, previous.areas, nowMillis)
      _ <- store.writeShadowState(replayed)
      spiVerified <- store.verifyShadowSlot()
      shadowHealthy =
        spiVerified &&
          replayed.lifecycle == ProjectionLifecycle.Running &&
          InvariantValidator.findFirstBreach(replayed).isEmpty
      marked <- extractState(
        ReadSideFold.rebuildBlueGreen(started, RebuildBlueGreenAction.MarkShadowReady(shadowHealthy))
      )
      _ <- store.commitBlueGreenSwap()
      swapped <- extractState(ReadSideFold.rebuildBlueGreen(marked, RebuildBlueGreenAction.CommitSwap))
      finalState = replayed.copy(
        lifecycle = swapped.lifecycle,
        activeSlot = swapped.activeSlot,
        journalCursor = swapped.journalCursor
      )
      _ <- store.saveState(finalState)
    } yield finalState

    attempt match {
      case ok @ Right(_) => ok
      case Left(err) =>
        if (store.activeSlot == previous.activeSlot) {
          val _ = store.discardShadowSlot()
          val _ = store.saveState(previous)
        }
        Left(err)
    }
  }

  /** Prunes `TimelineView` entries older than configured `settings.timelineRetentionDays`. */
  def pruneExpiredTimeline(nowMillis: Long): Either[RejectCode, Int] = {
    val cutoff = nowMillis - settings.timelineRetentionMillis
    store.pruneTimelineOlderThan(cutoff)
  }

  private def discardShadowIfRebuilding(lifecycle: ProjectionLifecycle): Either[RejectCode, Unit] =
    lifecycle match {
      case ProjectionLifecycle.Rebuilding(_, _, _, _) => store.discardShadowSlot()
      case _ => Right(())
    }

  private def catchUpFromState(
      current: ReadSideProjectionState,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] =
    current.lifecycle match {
      case ProjectionLifecycle.Halted(_) | ProjectionLifecycle.Rebuilding(_, _, _, _) =>
        Right(current)
      case ProjectionLifecycle.Running =>
        val seededCurrent = applyConfiguredAreaCapacities(current, nowMillis)
        for {
          headSeq <- source.headGlobalSeq()
          batch <- source.pollAfter(seededCurrent.lastGlobalSeq, settings.batchCommitSize)
          folded <- foldBatch(seededCurrent, batch, headSeq, nowMillis)
          next =
            if (folded.lifecycle == ProjectionLifecycle.Running && batch.isEmpty) {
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
          case ProjectionLifecycle.Running =>
            val morePending = env.globalSeq < headSeq
            ReadSideFold.ingestEnvelope(st, env, IngestEnvelopeContext(moreJournalPending = morePending)) match {
              case ProjectionOutcome.Rejected(code) => Left(code)
              case ProjectionOutcome.SucceededEmpty(folded) =>
                validateAfterFold(folded, nowMillis)
              case ProjectionOutcome.Transitioned(_, _, folded) =>
                validateAfterFold(folded, nowMillis)
            }
          case ProjectionLifecycle.Halted(_) | ProjectionLifecycle.Rebuilding(_, _, _, _) =>
            Right(st)
        }
      }
    }

  private def validateAfterFold(
      folded: ReadSideProjectionState,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] =
    folded.lifecycle match {
      case ProjectionLifecycle.Running =>
        extractState(InvariantValidator.validate(folded, InvariantCheckWitness.Clean, nowMillis))
      case ProjectionLifecycle.Halted(_) | ProjectionLifecycle.Rebuilding(_, _, _, _) =>
        Right(folded)
    }

  private def replayAllIntoShadow(
      shadowSlot: BlueGreenSlot,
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
          replaySingleShadowBatch(acc, headSeq, nowMillis) match {
            case Left(err) => Left(err)
            case Right(next) if next.lifecycle == ProjectionLifecycle.Running =>
              loop(next)
            case Right(haltedOrDone) =>
              Right(haltedOrDone)
          }
      }

    val initialShadow = seedInitialShadowAreas(
      ReadSideProjectionState(activeSlot = shadowSlot, journalCursor = JournalCursorStatus.Lagging),
      previousAreas,
      nowMillis
    )
    loop(initialShadow)
  }

  private def seedInitialShadowAreas(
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

  private def replaySingleShadowBatch(
      acc: ReadSideProjectionState,
      headSeq: Long,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] =
    source.pollAfter(acc.lastGlobalSeq, settings.batchCommitSize).flatMap { batch =>
      if (batch.isEmpty) {
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionShadowVerificationFailed))
      } else {
        foldBatch(acc, batch, headSeq, nowMillis).flatMap { next =>
          if (next.lifecycle == ProjectionLifecycle.Running && next.lastGlobalSeq <= acc.lastGlobalSeq) {
            Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionShadowVerificationFailed))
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

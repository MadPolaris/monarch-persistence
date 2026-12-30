package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._

/** Focused read-only query executor backing `ReadSideHttpRoutes` (`<= 600` LOC, `CCN <= 10`). Purely reads from
  * `ReadSideStoreSpi`, `JournalHeadSeqProvider`, and `FdcProgressSampler` with zero writes.
  */
private[readside] final class ReadSideQueryHandler(
    config: ReadSideApiConfig,
    store: ReadSideStoreSpi,
    headProvider: JournalHeadSeqProvider,
    fdcSampler: FdcProgressSampler,
    stateProvider: () => ReadSideApiState,
    clockMillis: () => Long
) {

  def loadHealth(): Either[RejectCode, MonitorHealthResponse] =
    for {
      serving <- store.servingStatus()
      headSeq <- headProvider.currentHeadSeq()
      violations <- store.listViolations(config.maxPageLimit, 0)
    } yield {
      val lag = math.max(0L, headSeq - serving.lastGlobalSeq)
      val hasFaultOrStickyHalt = serving.lifecycle match {
        case ProjectionLifecycle.Halted(_) | ProjectionLifecycle.Rebuilding(Some(_), _, _) => true
        case ProjectionLifecycle.Running | ProjectionLifecycle.Rebuilding(None, _, _) => false
      }
      val invStatus =
        if (hasFaultOrStickyHalt || violations.nonEmpty) ReadSideApiConstants.InvariantStatusFailHalted
        else ReadSideApiConstants.InvariantStatusPass
      val lagMillis = if (lag > 0L) config.lagDegradedThresholdMillis else 0L
      val mode = dataSourceModeFor(serving.lifecycle)
      MonitorHealthResponse(
        projectedSeq = serving.lastGlobalSeq,
        journalHeadSeq = headSeq,
        lag = lag,
        lagMillis = lagMillis,
        invariantStatus = invStatus,
        projectionPhase = serving.lifecycle.phaseName,
        projectionHealth = stateProvider().projectionHealth.name,
        dataSourceMode = mode,
        violationCount = violations.size
      )
    }

  def loadSnapshot(
      workOrderFilter: Option[WorkOrderId],
      limit: Int,
      offset: Int
  ): Either[RejectCode, MonitorSnapshotResponse] =
    store.servingStatus().flatMap { serving =>
      serving.lifecycle match {
        case ProjectionLifecycle.Rebuilding(preservedCause, _, _) =>
          // Honest single-slot rebuild visibility: never serve partial/stale rows pretending to be live data,
          // and preserve sticky halt visibility on spatialSummary.i11Status (`R-20`/`R-24`).
          Right(
            MonitorSnapshotResponse(
              snapshotSeq = serving.lastGlobalSeq,
              projectionPhase = serving.lifecycle.phaseName,
              dataSourceMode = dataSourceModeFor(serving.lifecycle),
              workOrders = Vector.empty,
              lots = Vector.empty,
              controlPlane = ControlPlaneView.Empty,
              areas = Vector.empty,
              violations = Vector.empty,
              limit = limit,
              offset = offset,
              spatialSummary = rebuildingSpatialSummary(preservedCause)
            )
          )
        case ProjectionLifecycle.Running | ProjectionLifecycle.Halted(_) =>
          for {
            workOrders <- workOrderFilter match {
              case Some(woId) => store.getWorkOrder(woId).map(_.toVector)
              case None => store.listWorkOrders(limit, offset)
            }
            lots <- loadSnapshotLots(workOrderFilter, workOrders, limit, offset)
            cp <- store.getControlPlane()
            areas <- store.listEquipmentAreas()
            violations <- store.listViolations(limit, offset)
            custodyPools <- store.listCustodyPools(None, limit, offset)
            transfers <- store.listDeliveryTransfers(workOrderFilter, None, limit, offset)
            reBatches <- store.listCustodyReBatches(workOrderFilter, limit, offset)
            fullState <- store.loadStateWithoutTimeline()
          } yield MonitorSnapshotResponse(
            snapshotSeq = serving.lastGlobalSeq,
            projectionPhase = serving.lifecycle.phaseName,
            dataSourceMode = dataSourceModeFor(serving.lifecycle),
            workOrders = workOrders,
            lots = lots,
            controlPlane = cp,
            areas = areas,
            violations = violations,
            limit = limit,
            offset = offset,
            custodyPools = custodyPools,
            deliveryTransfers = transfers,
            custodyReBatches = reBatches,
            spatialSummary = SpatialConservationValidator.computeSummary(fullState)
          )
      }
    }

  def loadCustodyPools(
      boundAreaFilter: Option[AreaId],
      limit: Int,
      offset: Int
  ): Either[RejectCode, CustodyPoolsQueryResponse] =
    store.servingStatus().flatMap { serving =>
      serving.lifecycle match {
        case ProjectionLifecycle.Rebuilding(preservedCause, _, _) =>
          Right(
            CustodyPoolsQueryResponse(
              snapshotSeq = serving.lastGlobalSeq,
              projectionPhase = serving.lifecycle.phaseName,
              dataSourceMode = dataSourceModeFor(serving.lifecycle),
              boundAreaFilter = boundAreaFilter,
              custodyPools = Vector.empty,
              spatialSummary = rebuildingSpatialSummary(preservedCause),
              limit = limit,
              offset = offset
            )
          )
        case ProjectionLifecycle.Running | ProjectionLifecycle.Halted(_) =>
          for {
            pools <- store.listCustodyPools(boundAreaFilter, limit, offset)
            fullState <- store.loadStateWithoutTimeline()
          } yield CustodyPoolsQueryResponse(
            snapshotSeq = serving.lastGlobalSeq,
            projectionPhase = serving.lifecycle.phaseName,
            dataSourceMode = dataSourceModeFor(serving.lifecycle),
            boundAreaFilter = boundAreaFilter,
            custodyPools = pools,
            spatialSummary = SpatialConservationValidator.computeSummary(fullState),
            limit = limit,
            offset = offset
          )
      }
    }

  def loadDeliveryTransfers(
      workOrderFilter: Option[WorkOrderId],
      stageFilter: Option[String],
      limit: Int,
      offset: Int
  ): Either[RejectCode, DeliveryTransfersQueryResponse] =
    store.servingStatus().flatMap { serving =>
      serving.lifecycle match {
        case ProjectionLifecycle.Rebuilding(_, _, _) =>
          Right(
            DeliveryTransfersQueryResponse(
              snapshotSeq = serving.lastGlobalSeq,
              projectionPhase = serving.lifecycle.phaseName,
              dataSourceMode = dataSourceModeFor(serving.lifecycle),
              workOrderFilter = workOrderFilter,
              stageFilter = stageFilter,
              transfers = Vector.empty,
              reBatches = Vector.empty,
              limit = limit,
              offset = offset
            )
          )
        case ProjectionLifecycle.Running | ProjectionLifecycle.Halted(_) =>
          for {
            transfers <- store.listDeliveryTransfers(workOrderFilter, stageFilter, limit, offset)
            reBatches <- store.listCustodyReBatches(workOrderFilter, limit, offset)
          } yield DeliveryTransfersQueryResponse(
            snapshotSeq = serving.lastGlobalSeq,
            projectionPhase = serving.lifecycle.phaseName,
            dataSourceMode = dataSourceModeFor(serving.lifecycle),
            workOrderFilter = workOrderFilter,
            stageFilter = stageFilter,
            transfers = transfers,
            reBatches = reBatches,
            limit = limit,
            offset = offset
          )
      }
    }

  def loadWorkOrderDetail(
      wo: WorkOrderView,
      limit: Int,
      offset: Int
  ): Either[RejectCode, WorkOrderDetailResponse] =
    store
      .listLotsByWorkOrder(wo.workOrderId, limit, offset)
      .map(lots => WorkOrderDetailResponse(wo, lots, limit, offset))

  def buildLotDetail(lot: LotView): LotDetailResponse =
    LotDetailResponse(lot.copy(activeProcessBatches = lot.activeProcessBatches.filter(_.itemCount > 0L)))

  def loadLotBranches(
      origId: OriginalLotId,
      limit: Int,
      offset: Int
  ): Either[RejectCode, LotBranchesResponse] =
    store
      .listBranchesByLot(origId, limit, offset)
      .map { case (edges, branches) => LotBranchesResponse(origId, edges, branches, limit, offset) }

  def buildAreaDetail(area: EquipmentAreaView, limit: Int, offset: Int): AreaDetailResponse =
    AreaDetailResponse(
      area = area,
      totalUnits = area.totalUnits,
      availableUnits = area.availableUnits,
      busyUnits = area.busyUnits,
      alertUnits = area.alertUnits,
      waitRatePct = area.waitRatePct,
      safeForPatch = area.safeForPatch,
      units = area.units.slice(offset, offset + limit),
      queuedBatches = area.queuedBatches.slice(offset, offset + limit),
      limit = limit,
      offset = offset
    )

  def loadControlPlane(scopeOpt: Option[String]): Either[RejectCode, ControlPlaneDetailResponse] =
    store.getControlPlane().map(cp => ControlPlaneDetailResponse(scopeOpt, cp))

  def loadTimeline(
      corrOpt: Option[String],
      aggOpt: Option[String],
      fromSeq: Long,
      limit: Int
  ): Either[RejectCode, TimelineQueryResponse] = {
    val queried = (corrOpt, aggOpt) match {
      case (Some(corr), Some(agg)) =>
        store
          .queryTimelineByCorrelation(corr, fromSeq, config.maxPageLimit)
          .map(_.filter(_.aggregateId == agg).take(limit))
      case (Some(corr), None) =>
        store.queryTimelineByCorrelation(corr, fromSeq, limit)
      case (None, Some(agg)) =>
        store.queryTimelineByAggregate(agg, fromSeq, limit)
      case (None, None) =>
        Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.TimelineFilterRequired400))
    }
    queried.map(entries => TimelineQueryResponse(corrOpt, aggOpt, fromSeq, limit, entries))
  }

  def loadViolations(limit: Int, offset: Int): Either[RejectCode, ViolationsQueryResponse] =
    store.listViolations(limit, offset).map(v => ViolationsQueryResponse(limit, offset, v))

  def findEquipmentUnit(eqId: EquipmentId): Either[RejectCode, Option[EquipmentUnitRow]] =
    store.listEquipmentAreas().map(_.flatMap(_.units).find(_.equipmentId == eqId))

  def sampleEquipmentProgress(
      eqId: EquipmentId,
      unit: EquipmentUnitRow,
      window: Option[String],
      highFreq: Boolean
  ): Either[RejectCode, EquipmentProgressResponse] =
    fdcSampler.sample(eqId, unit, window, highFreq, clockMillis())

  private def rebuildingSpatialSummary(preservedCause: Option[HaltCause]): SpatialConservationSummary = {
    val status =
      if (preservedCause.isDefined) ReadSideApiConstants.InvariantStatusFailHalted
      else ReadSideApiConstants.InvariantStatusPass
    SpatialConservationSummary.Empty.copy(i11Status = status)
  }

  private def dataSourceModeFor(lifecycle: ProjectionLifecycle): String =
    lifecycle match {
      case ProjectionLifecycle.Rebuilding(_, _, _) => ReadSideApiConstants.DataSourceModeReplay
      case ProjectionLifecycle.Running | ProjectionLifecycle.Halted(_) => ReadSideApiConstants.DataSourceModeLive
    }

  private def loadSnapshotLots(
      workOrderFilter: Option[WorkOrderId],
      workOrders: Vector[WorkOrderView],
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[LotView]] =
    workOrderFilter match {
      case Some(woId) => store.listLotsByWorkOrder(woId, limit, offset)
      case None =>
        workOrders.foldLeft[Either[RejectCode, Vector[LotView]]](Right(Vector.empty)) { (acc, wo) =>
          acc.flatMap { collected =>
            val remaining = limit - collected.size
            if (remaining <= 0) Right(collected)
            else store.listLotsByWorkOrder(wo.workOrderId, remaining, 0).map(collected ++ _)
          }
        }
    }
}

private[readside] object ReadSideQueryHandler {

  private val BadRequestCodes: Set[String] = Set(
    ReadSideApiRejectCodes.HttpBadRequest400,
    ReadSideApiRejectCodes.TimelineFilterRequired400,
    ReadSideApiRejectCodes.HttpIdentityMismatch400,
    ReadSideApiRejectCodes.HttpInvalidPagination400,
    ReadSideApiRejectCodes.HttpPageLimitExceeded400,
    ReadSideApiRejectCodes.SseInvalidLastSeenSeq400,
    ReadSideApiRejectCodes.SseFutureSeq400
  )

  private val NotFoundCodes: Set[String] = Set(
    ReadSideApiRejectCodes.HttpNotFound404,
    ReadSideApiRejectCodes.HttpEntityNotFound404,
    ReadSideApiRejectCodes.HttpEquipmentNotFound404
  )

  def statusForRejectCode(businessCode: String): Int =
    if (businessCode == ReadSideApiRejectCodes.HttpMethodNotAllowed405) ReadSideApiConstants.StatusMethodNotAllowed
    else if (businessCode == ReadSideApiRejectCodes.HttpPayloadTooLarge413) ReadSideApiConstants.StatusPayloadTooLarge
    else if (businessCode == ReadSideApiRejectCodes.HttpUnauthorized401) ReadSideApiConstants.StatusUnauthorized
    else if (businessCode == ReadSideApiRejectCodes.HttpForbiddenTokenIsolation403) ReadSideApiConstants.StatusForbidden
    else if (NotFoundCodes.contains(businessCode)) ReadSideApiConstants.StatusNotFound
    else if (BadRequestCodes.contains(businessCode)) ReadSideApiConstants.StatusBadRequest
    else if (businessCode == ReadSideApiRejectCodes.FdcHighFreqDeferredP2501) ReadSideApiConstants.StatusNotImplemented
    else if (
      businessCode == ReadSideApiRejectCodes.ApiServerStopped ||
      businessCode == ReadSideApiRejectCodes.SseClientCapacityExceeded503
    ) ReadSideApiConstants.StatusServiceUnavailable
    else ReadSideApiConstants.StatusInternalServerError
}

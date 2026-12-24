package net.imadz.monarch.persistence.workorder

import net.imadz.monarch.domain._

/** Sealed journal event hierarchy for `WorkOrderEntity` (strictly 1:1 with P0 §2 rows 1-5: 5 events). */
sealed trait WorkOrderEvent

object WorkOrderEvent {

  /** Row 1 (`wo.WorkOrderActivated.v1`). */
  final case class WorkOrderActivated(
      activationKey: ActivationKey,
      workOrderId: WorkOrderId,
      paramFingerprint: String,
      parentActivationKey: Option[ActivationKey],
      conwipLimit: WorkOrderConwipLimit,
      totalRegisteredItems: Option[Long],
      totalRegisteredAmountMinor: Option[Long],
      activatedAtMillis: Long
  ) extends WorkOrderEvent

  /** Row 2 (`wo.WorkOrderPhaseChanged.v1`). */
  final case class WorkOrderPhaseChanged(
      newPhase: WorkOrderPhase,
      changedAtMillis: Long
  ) extends WorkOrderEvent

  /** Row 3 (`wo.WorkOrderTombstoned.v1`). */
  final case class WorkOrderTombstoned(
      tombstone: ActivationTombstone,
      tombstonedAtMillis: Long
  ) extends WorkOrderEvent

  /** Row 4 (`wo.FeederCursorAdvanced.v1`). */
  final case class FeederCursorAdvanced(
      outcomeKind: String,
      feederBlockedBy: FeederBlockedBy,
      nextCursor: FeederCursor,
      processBatchId: Option[ProcessBatchId],
      itemKey: Option[String],
      itemCount: Long,
      amountMinor: Long,
      byteSize: Long,
      rejectCode: Option[RejectCode],
      atMillis: Long
  ) extends WorkOrderEvent

  /** Row 5 (`wo.WorkOrderConwipUpdated.v1`). */
  final case class WorkOrderConwipUpdated(
      deltaInFlightItems: Long,
      deltaUncertainHeldItems: Long,
      deltaPendingBreakpointItems: Long,
      deltaCompletedItems: Long,
      deltaFailedItems: Long,
      deltaInFlightAmountMinor: Long,
      deltaUncertainHeldAmountMinor: Long,
      deltaPendingBreakpointAmountMinor: Long,
      deltaCompletedAmountMinor: Long,
      deltaFailedAmountMinor: Long,
      deltaActiveWipBytes: Long,
      nextFeederBlockedBy: FeederBlockedBy,
      atMillis: Long
  ) extends WorkOrderEvent
}

/** Pure immutable event-sourced state of `WorkOrderEntity`.
  * Transient `tombstoneTimerActive` lives strictly in `WorkOrderEntity` runtime memory (reset to `false` on recovery).
  */
final case class WorkOrderState(
    workOrderId: WorkOrderId,
    activationRecord: Option[ActivationRecord] = None,
    tombstone: Option[ActivationTombstone] = None,
    conwipLimit: WorkOrderConwipLimit,
    feederCursor: FeederCursor = FeederCursor("", 0L),
    feederBlockedBy: FeederBlockedBy = FeederBlockedBy.None,
    processedItemKeys: Set[String] = Set.empty,
    totalRegisteredItems: Option[Long] = None,
    totalRegisteredAmountMinor: Option[Long] = None,
    scannedItems: Long = 0L,
    scannedAmountMinor: Long = 0L,
    dispatchedItems: Long = 0L,
    dispatchedAmountMinor: Long = 0L,
    businessRejectedItems: Long = 0L,
    businessRejectedAmountMinor: Long = 0L,
    completedItems: Long = 0L,
    completedAmountMinor: Long = 0L,
    failedItems: Long = 0L,
    failedAmountMinor: Long = 0L,
    inFlightItems: Long = 0L,
    inFlightAmountMinor: Long = 0L,
    uncertainHeldItems: Long = 0L,
    uncertainHeldAmountMinor: Long = 0L,
    pendingBreakpointItems: Long = 0L,
    pendingBreakpointAmountMinor: Long = 0L,
    activeWipBytes: Long = 0L,
    updatedAtMillis: Long = 0L
) {
  import WorkOrderEvent._

  def recordExists: Boolean = activationRecord.isDefined

  def tombstoned: Boolean = tombstone.isDefined

  def phaseName: String =
    if (tombstone.isDefined) {
      "Tombstoned"
    } else {
      activationRecord.map(_.phase) match {
        case None                              => "Uninitialized"
        case Some(_: WorkOrderPhase.Active)    => "Active"
        case Some(_: WorkOrderPhase.Held)      => "Held"
        case Some(_: WorkOrderPhase.Terminal)  => "Terminal"
      }
    }

  def terminalPhase: Option[WorkOrderPhase.Terminal] =
    activationRecord.map(_.phase).collect { case t: WorkOrderPhase.Terminal => t }

  def activeWipItems: Long =
    inFlightItems + uncertainHeldItems + pendingBreakpointItems

  def unscannedItems: Option[Long] =
    totalRegisteredItems.map(total => math.max(0L, total - scannedItems))

  def unscannedAmountMinor: Option[Long] =
    totalRegisteredAmountMinor.map(total => math.max(0L, total - scannedAmountMinor))

  def conwipUtilizationPct: Int =
    math.round(activeWipItems.toDouble * 100.0 / conwipLimit.maxInFlightItems.toDouble).toInt

  def toView(tombstoneTimerActive: Boolean): WorkOrderView = {
    val actKey    = activationRecord.map(_.activationKey).orElse(tombstone.map(_.activationKey))
    val parentKey = activationRecord.flatMap(_.parentActivationKey)
    val receipt = terminalPhase
      .map(_.receiptRef)
      .orElse(tombstone.map(_.terminalReceiptRef))
    WorkOrderView(
      workOrderId = workOrderId,
      activationKey = actKey,
      parentActivationKey = parentKey,
      phase = phaseName,
      recordExists = recordExists,
      tombstoned = tombstoned,
      terminalReceiptRef = receipt,
      tombstoneTimerActive = tombstoneTimerActive,
      conwipLimit = conwipLimit,
      activeWipItems = activeWipItems,
      activeWipBytes = activeWipBytes,
      conwipUtilizationPct = conwipUtilizationPct,
      totalRegisteredItems = totalRegisteredItems,
      totalRegisteredAmountMinor = totalRegisteredAmountMinor,
      scannedItems = scannedItems,
      scannedAmountMinor = scannedAmountMinor,
      unscannedItems = unscannedItems,
      unscannedAmountMinor = unscannedAmountMinor,
      dispatchedItems = dispatchedItems,
      dispatchedAmountMinor = dispatchedAmountMinor,
      businessRejectedItems = businessRejectedItems,
      businessRejectedAmountMinor = businessRejectedAmountMinor,
      completedItems = completedItems,
      completedAmountMinor = completedAmountMinor,
      failedItems = failedItems,
      failedAmountMinor = failedAmountMinor,
      inFlightItems = inFlightItems,
      inFlightAmountMinor = inFlightAmountMinor,
      uncertainHeldItems = uncertainHeldItems,
      uncertainHeldAmountMinor = uncertainHeldAmountMinor,
      pendingBreakpointItems = pendingBreakpointItems,
      pendingBreakpointAmountMinor = pendingBreakpointAmountMinor,
      feederCursor = feederCursor,
      feederBlockedBy = feederBlockedBy,
      updatedAtMillis = updatedAtMillis
    )
  }

  def applyEvent(event: WorkOrderEvent): WorkOrderState = event match {
    case e: WorkOrderActivated     => applyActivated(e)
    case e: WorkOrderPhaseChanged  => applyPhaseChanged(e)
    case e: WorkOrderTombstoned    => applyTombstoned(e)
    case e: FeederCursorAdvanced   => applyFeederAdvanced(e)
    case e: WorkOrderConwipUpdated => applyConwipUpdated(e)
  }

  private def applyActivated(ev: WorkOrderActivated): WorkOrderState = {
    val rec = ActivationRecord(
      activationKey = ev.activationKey,
      workOrderId = ev.workOrderId,
      paramFingerprint = ev.paramFingerprint,
      phase = WorkOrderPhase.Active("Active"),
      parentActivationKey = ev.parentActivationKey
    )
    WorkOrderState(
      workOrderId = ev.workOrderId,
      activationRecord = Some(rec),
      tombstone = None,
      conwipLimit = ev.conwipLimit,
      feederCursor = FeederCursor("", 0L),
      feederBlockedBy = FeederBlockedBy.None,
      processedItemKeys = Set.empty,
      totalRegisteredItems = ev.totalRegisteredItems,
      totalRegisteredAmountMinor = ev.totalRegisteredAmountMinor,
      updatedAtMillis = ev.activatedAtMillis
    )
  }

  private def applyPhaseChanged(ev: WorkOrderPhaseChanged): WorkOrderState =
    activationRecord match {
      case None => this
      case Some(rec) =>
        val nextBlocked = ev.newPhase match {
          case _: WorkOrderPhase.Terminal => FeederBlockedBy.None
          case _                          => feederBlockedBy
        }
        copy(
          activationRecord = Some(rec.copy(phase = ev.newPhase)),
          feederBlockedBy = nextBlocked,
          updatedAtMillis = ev.changedAtMillis
        )
    }

  private def applyTombstoned(ev: WorkOrderTombstoned): WorkOrderState =
    copy(
      activationRecord = None,
      tombstone = Some(ev.tombstone),
      feederBlockedBy = FeederBlockedBy.None,
      updatedAtMillis = ev.tombstonedAtMillis
    )

  private def applyFeederAdvanced(ev: FeederCursorAdvanced): WorkOrderState =
    ev.outcomeKind match {
      case "Dispatched" =>
        copy(
          feederCursor = ev.nextCursor,
          feederBlockedBy = ev.feederBlockedBy,
          processedItemKeys = ev.itemKey.fold(processedItemKeys)(processedItemKeys + _),
          scannedItems = scannedItems + ev.itemCount,
          scannedAmountMinor = scannedAmountMinor + ev.amountMinor,
          dispatchedItems = dispatchedItems + ev.itemCount,
          dispatchedAmountMinor = dispatchedAmountMinor + ev.amountMinor,
          inFlightItems = inFlightItems + ev.itemCount,
          inFlightAmountMinor = inFlightAmountMinor + ev.amountMinor,
          activeWipBytes = activeWipBytes + ev.byteSize,
          updatedAtMillis = ev.atMillis
        )
      case "BusinessRejected" =>
        copy(
          feederCursor = ev.nextCursor,
          feederBlockedBy = ev.feederBlockedBy,
          processedItemKeys = ev.itemKey.fold(processedItemKeys)(processedItemKeys + _),
          scannedItems = scannedItems + ev.itemCount,
          scannedAmountMinor = scannedAmountMinor + ev.amountMinor,
          businessRejectedItems = businessRejectedItems + ev.itemCount,
          businessRejectedAmountMinor = businessRejectedAmountMinor + ev.amountMinor,
          updatedAtMillis = ev.atMillis
        )
      case _ =>
        copy(
          feederBlockedBy = ev.feederBlockedBy,
          updatedAtMillis = ev.atMillis
        )
    }

  private def applyConwipUpdated(ev: WorkOrderConwipUpdated): WorkOrderState =
    copy(
      inFlightItems = inFlightItems + ev.deltaInFlightItems,
      uncertainHeldItems = uncertainHeldItems + ev.deltaUncertainHeldItems,
      pendingBreakpointItems = pendingBreakpointItems + ev.deltaPendingBreakpointItems,
      completedItems = completedItems + ev.deltaCompletedItems,
      failedItems = failedItems + ev.deltaFailedItems,
      inFlightAmountMinor = inFlightAmountMinor + ev.deltaInFlightAmountMinor,
      uncertainHeldAmountMinor = uncertainHeldAmountMinor + ev.deltaUncertainHeldAmountMinor,
      pendingBreakpointAmountMinor = pendingBreakpointAmountMinor + ev.deltaPendingBreakpointAmountMinor,
      completedAmountMinor = completedAmountMinor + ev.deltaCompletedAmountMinor,
      failedAmountMinor = failedAmountMinor + ev.deltaFailedAmountMinor,
      activeWipBytes = activeWipBytes + ev.deltaActiveWipBytes,
      feederBlockedBy = ev.nextFeederBlockedBy,
      updatedAtMillis = ev.atMillis
    )
}

object WorkOrderState {
  def empty(workOrderId: WorkOrderId, conwipLimit: WorkOrderConwipLimit): WorkOrderState =
    WorkOrderState(workOrderId = workOrderId, conwipLimit = conwipLimit)
}

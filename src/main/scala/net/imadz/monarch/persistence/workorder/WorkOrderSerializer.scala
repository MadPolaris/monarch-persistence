package net.imadz.monarch.persistence.workorder

import akka.actor.ExtendedActorSystem
import akka.serialization.SerializerWithStringManifest
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.workorder.proto._

/** Pure protobuf serializer for `WorkOrderEvent` and `WorkOrderState` (zero Java/Jackson serialization).
  * Rejects unknown manifests, unknown schema versions, empty oneofs, and invalid enum codes fail-closed.
  */
final class WorkOrderSerializer(system: ExtendedActorSystem) extends SerializerWithStringManifest {
  import WorkOrderSerializer._

  override def identifier: Int = Identifier

  override def manifest(o: AnyRef): String = o match {
    case _: WorkOrderEvent => EventManifest
    case _: WorkOrderState => StateManifest
    case other             => throw new IllegalArgumentException(s"Unsupported work order type: ${other.getClass.getName}")
  }

  override def toBinary(o: AnyRef): Array[Byte] = o match {
    case ev: WorkOrderEvent => eventToProto(ev).toByteArray
    case st: WorkOrderState => stateToProto(st).toByteArray
    case other              => throw new IllegalArgumentException(s"Unsupported work order type: ${other.getClass.getName}")
  }

  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = manifest match {
    case EventManifest => eventFromProto(WorkOrderEventPO.parseFrom(bytes))
    case StateManifest => stateFromProto(WorkOrderStatePO.parseFrom(bytes))
    case other         => throw new IllegalArgumentException(s"Unknown work order manifest: $other")
  }
}

object WorkOrderSerializer {
  val Identifier: Int       = 77102174
  val EventManifest: String = "WOE1"
  val StateManifest: String = "WOS1"
  val CurrentSchemaVersion  = 1

  private val PhaseActive: Int   = 1
  private val PhaseHeld: Int     = 2
  private val PhaseTerminal: Int = 3

  private val BlockedNone: Int          = 1
  private val BlockedConwip: Int        = 2
  private val BlockedFirstAreaFull: Int = 3
  private val BlockedStarved: Int       = 4

  private val OutcomeDispatched: Int       = 1
  private val OutcomeBusinessRejected: Int = 2
  private val OutcomeNotAccepted: Int      = 3
  private val OutcomeStarved: Int          = 4

  def eventToProto(event: WorkOrderEvent): WorkOrderEventPO = {
    import WorkOrderEvent._
    import WorkOrderEventPO.Event
    val arm = event match {
      case e: WorkOrderActivated =>
        Event.WorkOrderActivated(
          WoWorkOrderActivatedPO(
            activationKey = e.activationKey.value,
            workOrderId = e.workOrderId.value,
            paramFingerprint = e.paramFingerprint,
            parentActivationKey = e.parentActivationKey.map(_.value),
            conwipLimit = Some(conwipToProto(e.conwipLimit)),
            totalRegisteredItems = e.totalRegisteredItems,
            totalRegisteredAmountMinor = e.totalRegisteredAmountMinor,
            activatedAtMillis = e.activatedAtMillis
          )
        )
      case e: WorkOrderPhaseChanged =>
        Event.WorkOrderPhaseChanged(
          WoWorkOrderPhaseChangedPO(
            newPhase = Some(phaseToProto(e.newPhase)),
            changedAtMillis = e.changedAtMillis
          )
        )
      case e: WorkOrderTombstoned =>
        Event.WorkOrderTombstoned(
          WoWorkOrderTombstonedPO(
            tombstone = Some(tombstoneToProto(e.tombstone)),
            tombstonedAtMillis = e.tombstonedAtMillis
          )
        )
      case e: FeederCursorAdvanced =>
        Event.FeederCursorAdvanced(
          WoFeederCursorAdvancedPO(
            outcomeKind = outcomeKindToProto(e.outcomeKind),
            feederBlockedBy = blockedByToProto(e.feederBlockedBy),
            nextCursor = Some(cursorToProto(e.nextCursor)),
            processBatchId = e.processBatchId.map(_.value),
            itemKey = e.itemKey,
            itemCount = e.itemCount,
            amountMinor = e.amountMinor,
            byteSize = e.byteSize,
            rejectDisposition = e.rejectCode.map(c => dispositionToString(c.disposition)),
            rejectBusinessCode = e.rejectCode.map(_.businessCode),
            atMillis = e.atMillis
          )
        )
      case e: WorkOrderConwipUpdated =>
        Event.WorkOrderConwipUpdated(
          WoWorkOrderConwipUpdatedPO(
            deltaInFlightItems = e.deltaInFlightItems,
            deltaUncertainHeldItems = e.deltaUncertainHeldItems,
            deltaPendingBreakpointItems = e.deltaPendingBreakpointItems,
            deltaCompletedItems = e.deltaCompletedItems,
            deltaFailedItems = e.deltaFailedItems,
            deltaInFlightAmountMinor = e.deltaInFlightAmountMinor,
            deltaUncertainHeldAmountMinor = e.deltaUncertainHeldAmountMinor,
            deltaPendingBreakpointAmountMinor = e.deltaPendingBreakpointAmountMinor,
            deltaCompletedAmountMinor = e.deltaCompletedAmountMinor,
            deltaFailedAmountMinor = e.deltaFailedAmountMinor,
            deltaActiveWipBytes = e.deltaActiveWipBytes,
            nextFeederBlockedBy = blockedByToProto(e.nextFeederBlockedBy),
            atMillis = e.atMillis
          )
        )
    }
    WorkOrderEventPO(schemaVersion = CurrentSchemaVersion, event = arm)
  }

  def eventFromProto(po: WorkOrderEventPO): WorkOrderEvent = {
    import WorkOrderEvent._
    import WorkOrderEventPO.Event
    requireSchema(po.schemaVersion)
    po.event match {
      case Event.WorkOrderActivated(p) =>
        WorkOrderActivated(
          activationKey = ActivationKey(p.activationKey),
          workOrderId = WorkOrderId(p.workOrderId),
          paramFingerprint = p.paramFingerprint,
          parentActivationKey = p.parentActivationKey.map(ActivationKey.apply),
          conwipLimit = conwipFromProto(requireOpt(p.conwipLimit, "conwip_limit")),
          totalRegisteredItems = p.totalRegisteredItems,
          totalRegisteredAmountMinor = p.totalRegisteredAmountMinor,
          activatedAtMillis = p.activatedAtMillis
        )
      case Event.WorkOrderPhaseChanged(p) =>
        WorkOrderPhaseChanged(
          newPhase = phaseFromProto(requireOpt(p.newPhase, "new_phase")),
          changedAtMillis = p.changedAtMillis
        )
      case Event.WorkOrderTombstoned(p) =>
        WorkOrderTombstoned(
          tombstone = tombstoneFromProto(requireOpt(p.tombstone, "tombstone")),
          tombstonedAtMillis = p.tombstonedAtMillis
        )
      case Event.FeederCursorAdvanced(p) =>
        val rejectCodeOpt = (p.rejectDisposition, p.rejectBusinessCode) match {
          case (Some(disp), Some(code)) => Some(RejectCode(dispositionFromString(disp), code))
          case (None, None)             => None
          case _                        => throw new IllegalArgumentException("Incomplete reject_code fields in FeederCursorAdvanced")
        }
        FeederCursorAdvanced(
          outcomeKind = outcomeKindFromProto(p.outcomeKind),
          feederBlockedBy = blockedByFromProto(p.feederBlockedBy),
          nextCursor = cursorFromProto(requireOpt(p.nextCursor, "next_cursor")),
          processBatchId = p.processBatchId.map(ProcessBatchId.apply),
          itemKey = p.itemKey,
          itemCount = p.itemCount,
          amountMinor = p.amountMinor,
          byteSize = p.byteSize,
          rejectCode = rejectCodeOpt,
          atMillis = p.atMillis
        )
      case Event.WorkOrderConwipUpdated(p) =>
        WorkOrderConwipUpdated(
          deltaInFlightItems = p.deltaInFlightItems,
          deltaUncertainHeldItems = p.deltaUncertainHeldItems,
          deltaPendingBreakpointItems = p.deltaPendingBreakpointItems,
          deltaCompletedItems = p.deltaCompletedItems,
          deltaFailedItems = p.deltaFailedItems,
          deltaInFlightAmountMinor = p.deltaInFlightAmountMinor,
          deltaUncertainHeldAmountMinor = p.deltaUncertainHeldAmountMinor,
          deltaPendingBreakpointAmountMinor = p.deltaPendingBreakpointAmountMinor,
          deltaCompletedAmountMinor = p.deltaCompletedAmountMinor,
          deltaFailedAmountMinor = p.deltaFailedAmountMinor,
          deltaActiveWipBytes = p.deltaActiveWipBytes,
          nextFeederBlockedBy = blockedByFromProto(p.nextFeederBlockedBy),
          atMillis = p.atMillis
        )
      case Event.Empty =>
        throw new IllegalArgumentException("work order event with empty oneof")
    }
  }

  def stateToProto(state: WorkOrderState): WorkOrderStatePO =
    WorkOrderStatePO(
      schemaVersion = CurrentSchemaVersion,
      workOrderId = state.workOrderId.value,
      activationRecord = state.activationRecord.map(recordToProto),
      tombstone = state.tombstone.map(tombstoneToProto),
      conwipLimit = Some(conwipToProto(state.conwipLimit)),
      feederCursor = Some(cursorToProto(state.feederCursor)),
      feederBlockedBy = blockedByToProto(state.feederBlockedBy),
      processedItemKeys = state.processedItemKeys.toVector.sorted,
      totalRegisteredItems = state.totalRegisteredItems,
      totalRegisteredAmountMinor = state.totalRegisteredAmountMinor,
      scannedItems = state.scannedItems,
      scannedAmountMinor = state.scannedAmountMinor,
      dispatchedItems = state.dispatchedItems,
      dispatchedAmountMinor = state.dispatchedAmountMinor,
      businessRejectedItems = state.businessRejectedItems,
      businessRejectedAmountMinor = state.businessRejectedAmountMinor,
      completedItems = state.completedItems,
      completedAmountMinor = state.completedAmountMinor,
      failedItems = state.failedItems,
      failedAmountMinor = state.failedAmountMinor,
      inFlightItems = state.inFlightItems,
      inFlightAmountMinor = state.inFlightAmountMinor,
      uncertainHeldItems = state.uncertainHeldItems,
      uncertainHeldAmountMinor = state.uncertainHeldAmountMinor,
      pendingBreakpointItems = state.pendingBreakpointItems,
      pendingBreakpointAmountMinor = state.pendingBreakpointAmountMinor,
      activeWipBytes = state.activeWipBytes,
      updatedAtMillis = state.updatedAtMillis
    )

  def stateFromProto(po: WorkOrderStatePO): WorkOrderState = {
    requireSchema(po.schemaVersion)
    WorkOrderState(
      workOrderId = WorkOrderId(po.workOrderId),
      activationRecord = po.activationRecord.map(recordFromProto),
      tombstone = po.tombstone.map(tombstoneFromProto),
      conwipLimit = conwipFromProto(requireOpt(po.conwipLimit, "conwip_limit")),
      feederCursor = cursorFromProto(requireOpt(po.feederCursor, "feeder_cursor")),
      feederBlockedBy = blockedByFromProto(po.feederBlockedBy),
      processedItemKeys = po.processedItemKeys.toSet,
      totalRegisteredItems = po.totalRegisteredItems,
      totalRegisteredAmountMinor = po.totalRegisteredAmountMinor,
      scannedItems = po.scannedItems,
      scannedAmountMinor = po.scannedAmountMinor,
      dispatchedItems = po.dispatchedItems,
      dispatchedAmountMinor = po.dispatchedAmountMinor,
      businessRejectedItems = po.businessRejectedItems,
      businessRejectedAmountMinor = po.businessRejectedAmountMinor,
      completedItems = po.completedItems,
      completedAmountMinor = po.completedAmountMinor,
      failedItems = po.failedItems,
      failedAmountMinor = po.failedAmountMinor,
      inFlightItems = po.inFlightItems,
      inFlightAmountMinor = po.inFlightAmountMinor,
      uncertainHeldItems = po.uncertainHeldItems,
      uncertainHeldAmountMinor = po.uncertainHeldAmountMinor,
      pendingBreakpointItems = po.pendingBreakpointItems,
      pendingBreakpointAmountMinor = po.pendingBreakpointAmountMinor,
      activeWipBytes = po.activeWipBytes,
      updatedAtMillis = po.updatedAtMillis
    )
  }

  private def conwipToProto(c: WorkOrderConwipLimit): WoConwipLimitPO =
    WoConwipLimitPO(c.maxInFlightItems, c.maxInFlightBytes)

  private def conwipFromProto(p: WoConwipLimitPO): WorkOrderConwipLimit =
    WorkOrderConwipLimit
      .create(p.maxInFlightItems, p.maxInFlightBytes)
      .fold(c => throw new IllegalArgumentException(c.businessCode), identity)

  private def phaseToProto(phase: WorkOrderPhase): WoPhasePO = phase match {
    case WorkOrderPhase.Active(stage)          => WoPhasePO(kind = PhaseActive, stage = stage)
    case WorkOrderPhase.Held(reason)           => WoPhasePO(kind = PhaseHeld, reasonCode = reason)
    case WorkOrderPhase.Terminal(ref, atMillis) => WoPhasePO(kind = PhaseTerminal, receiptRef = ref, terminalAtMillis = atMillis)
  }

  private def phaseFromProto(po: WoPhasePO): WorkOrderPhase = po.kind match {
    case PhaseActive   => WorkOrderPhase.Active(po.stage)
    case PhaseHeld     => WorkOrderPhase.Held(po.reasonCode)
    case PhaseTerminal => WorkOrderPhase.Terminal(po.receiptRef, po.terminalAtMillis)
    case other         => throw new IllegalArgumentException(s"Unknown work order phase kind: $other")
  }

  private def recordToProto(r: ActivationRecord): WoActivationRecordPO =
    WoActivationRecordPO(
      activationKey = r.activationKey.value,
      workOrderId = r.workOrderId.value,
      paramFingerprint = r.paramFingerprint,
      phase = Some(phaseToProto(r.phase)),
      parentActivationKey = r.parentActivationKey.map(_.value)
    )

  private def recordFromProto(po: WoActivationRecordPO): ActivationRecord =
    ActivationRecord(
      activationKey = ActivationKey(po.activationKey),
      workOrderId = WorkOrderId(po.workOrderId),
      paramFingerprint = po.paramFingerprint,
      phase = phaseFromProto(requireOpt(po.phase, "phase")),
      parentActivationKey = po.parentActivationKey.map(ActivationKey.apply)
    )

  private def tombstoneToProto(t: ActivationTombstone): WoActivationTombstonePO =
    WoActivationTombstonePO(
      activationKey = t.activationKey.value,
      workOrderId = t.workOrderId.value,
      paramFingerprint = t.paramFingerprint,
      terminalReceiptRef = t.terminalReceiptRef,
      terminalAtMillis = t.terminalAtMillis
    )

  private def tombstoneFromProto(po: WoActivationTombstonePO): ActivationTombstone =
    ActivationTombstone(
      activationKey = ActivationKey(po.activationKey),
      workOrderId = WorkOrderId(po.workOrderId),
      paramFingerprint = po.paramFingerprint,
      terminalReceiptRef = po.terminalReceiptRef,
      terminalAtMillis = po.terminalAtMillis
    )

  private def cursorToProto(c: FeederCursor): WoFeederCursorPO =
    WoFeederCursorPO(c.sortKey, c.epoch)

  private def cursorFromProto(po: WoFeederCursorPO): FeederCursor =
    FeederCursor(po.sortKey, po.epoch)

  private def blockedByToProto(b: FeederBlockedBy): Int = b match {
    case FeederBlockedBy.None          => BlockedNone
    case FeederBlockedBy.Conwip        => BlockedConwip
    case FeederBlockedBy.FirstAreaFull => BlockedFirstAreaFull
    case FeederBlockedBy.Starved       => BlockedStarved
  }

  private def blockedByFromProto(code: Int): FeederBlockedBy = code match {
    case BlockedNone          => FeederBlockedBy.None
    case BlockedConwip        => FeederBlockedBy.Conwip
    case BlockedFirstAreaFull => FeederBlockedBy.FirstAreaFull
    case BlockedStarved       => FeederBlockedBy.Starved
    case other                => throw new IllegalArgumentException(s"Unknown feeder blockedBy code: $other")
  }

  private def outcomeKindToProto(kind: String): Int = kind match {
    case "Dispatched"       => OutcomeDispatched
    case "BusinessRejected" => OutcomeBusinessRejected
    case "NotAccepted"      => OutcomeNotAccepted
    case "Starved"          => OutcomeStarved
    case other              => throw new IllegalArgumentException(s"Unknown feeder outcome kind: $other")
  }

  private def outcomeKindFromProto(code: Int): String = code match {
    case OutcomeDispatched       => "Dispatched"
    case OutcomeBusinessRejected => "BusinessRejected"
    case OutcomeNotAccepted      => "NotAccepted"
    case OutcomeStarved          => "Starved"
    case other                   => throw new IllegalArgumentException(s"Unknown feeder outcome kind code: $other")
  }

  private def dispositionToString(d: RejectDisposition): String = d match {
    case RejectDisposition.Harmless           => "Harmless"
    case RejectDisposition.Retryable          => "Retryable"
    case RejectDisposition.DangerousKeepAlive => "DangerousKeepAlive"
  }

  private def dispositionFromString(s: String): RejectDisposition = s match {
    case "Harmless"           => RejectDisposition.Harmless
    case "Retryable"          => RejectDisposition.Retryable
    case "DangerousKeepAlive" => RejectDisposition.DangerousKeepAlive
    case other                => throw new IllegalArgumentException(s"Unknown reject disposition: $other")
  }

  private def requireSchema(version: Int): Unit =
    if (version != CurrentSchemaVersion) {
      throw new IllegalArgumentException(s"Unsupported work order schema version: $version")
    }

  private def requireOpt[A](opt: Option[A], field: String): A =
    opt.getOrElse(throw new IllegalArgumentException(s"Missing required protobuf field: $field"))
}

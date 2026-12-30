package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{
  ConveyanceUnitId,
  CustodyEntryId,
  CustodyLocationRef,
  CustodyPartitionId,
  CustodyPoolId,
  CustodyReservationId,
  CustodySlotId,
  ReBatchId,
  TransferId
}
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecValidators._
import play.api.libs.functional.syntax._
import play.api.libs.json._

import scala.util.Try

/** Fail-closed `play-json` boundary codecs derived via `Json.format` / `Json.valueFormat` (`R-21`). Declaration order
  * strictly follows inner-to-outer dependency order for Scala 2.13 macro implicit resolution. Note: `play-json`'s
  * `Json.format` macro expands internal type lambdas (`[A]Reads[A]`) that falsely trigger `Wart.Any`; suppression is
  * strictly scoped to this boundary macro-derivation object.
  */
@SuppressWarnings(Array("org.wartremover.warts.Any"))
private[readside] object ReadSideJsonCodecs {

  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)

  def jsonEscape(raw: String): String =
    Json.stringify(JsString(raw))

  def encode[A](value: A)(implicit writes: Writes[A]): String =
    Json.stringify(Json.toJson(value))

  def decode[A](json: String)(implicit reads: Reads[A]): Either[RejectCode, A] =
    Try(Json.parse(json)).toEither.left
      .map(_ => StoreErr)
      .flatMap { js =>
        js.validate[A] match {
          case JsSuccess(v, _) => Right(v)
          case JsError(_) => Left(StoreErr)
        }
      }

  private def keyReads[K](wrap: String => K): KeyReads[K] =
    KeyReads(key => JsSuccess(wrap(key)))

  private def keyWrites[K](unwrap: K => String): KeyWrites[K] =
    KeyWrites(unwrap)

  private def validatedFormat[A](base: OFormat[A], msg: String)(pred: A => Boolean): Format[A] =
    Format(base.filter(JsonValidationError(msg))(pred), base)

  // --- 1. Value-Class Formats (`Json.valueFormat` — zero hand-written Reads/Writes) ---

  implicit val workOrderIdFormat: Format[WorkOrderId] = Json.valueFormat[WorkOrderId]
  implicit val originalLotIdFormat: Format[OriginalLotId] = Json.valueFormat[OriginalLotId]
  implicit val lotIdFormat: Format[LotId] = Json.valueFormat[LotId]
  implicit val nodeIdFormat: Format[NodeId] = Json.valueFormat[NodeId]
  implicit val areaIdFormat: Format[AreaId] = Json.valueFormat[AreaId]
  implicit val equipmentIdFormat: Format[EquipmentId] = Json.valueFormat[EquipmentId]
  implicit val processBatchIdFormat: Format[ProcessBatchId] = Json.valueFormat[ProcessBatchId]
  implicit val equipmentAreaBatchIdFormat: Format[EquipmentAreaBatchId] = Json.valueFormat[EquipmentAreaBatchId]
  implicit val executionTokenIdFormat: Format[ExecutionTokenId] = Json.valueFormat[ExecutionTokenId]
  implicit val holdIdFormat: Format[HoldId] = Json.valueFormat[HoldId]
  implicit val branchIdFormat: Format[BranchId] = Json.valueFormat[BranchId]
  implicit val forkIdFormat: Format[ForkId] = Json.valueFormat[ForkId]
  implicit val breakpointRuleIdFormat: Format[BreakpointRuleId] = Json.valueFormat[BreakpointRuleId]
  implicit val custodyPoolIdFormat: Format[CustodyPoolId] = Json.valueFormat[CustodyPoolId]
  implicit val custodyPartitionIdFormat: Format[CustodyPartitionId] = Json.valueFormat[CustodyPartitionId]
  implicit val custodySlotIdFormat: Format[CustodySlotId] = Json.valueFormat[CustodySlotId]
  implicit val custodyReservationIdFormat: Format[CustodyReservationId] = Json.valueFormat[CustodyReservationId]
  implicit val custodyEntryIdFormat: Format[CustodyEntryId] = Json.valueFormat[CustodyEntryId]
  implicit val reBatchIdFormat: Format[ReBatchId] = Json.valueFormat[ReBatchId]
  implicit val transferIdFormat: Format[TransferId] = Json.valueFormat[TransferId]
  implicit val custodyLocationRefFormat: Format[CustodyLocationRef] = Json.valueFormat[CustodyLocationRef]
  implicit val conveyanceUnitIdFormat: Format[ConveyanceUnitId] = Json.valueFormat[ConveyanceUnitId]

  implicit val workOrderIdKeyReads: KeyReads[WorkOrderId] = keyReads(WorkOrderId.apply)
  implicit val workOrderIdKeyWrites: KeyWrites[WorkOrderId] = keyWrites(_.value)
  implicit val lotIdKeyReads: KeyReads[LotId] = keyReads(LotId.apply)
  implicit val lotIdKeyWrites: KeyWrites[LotId] = keyWrites(_.value)
  implicit val areaIdKeyReads: KeyReads[AreaId] = keyReads(AreaId.apply)
  implicit val areaIdKeyWrites: KeyWrites[AreaId] = keyWrites(_.value)
  implicit val equipmentIdKeyReads: KeyReads[EquipmentId] = keyReads(EquipmentId.apply)
  implicit val equipmentIdKeyWrites: KeyWrites[EquipmentId] = keyWrites(_.value)
  implicit val equipmentAreaBatchIdKeyReads: KeyReads[EquipmentAreaBatchId] = keyReads(EquipmentAreaBatchId.apply)
  implicit val equipmentAreaBatchIdKeyWrites: KeyWrites[EquipmentAreaBatchId] = keyWrites(_.value)
  implicit val nodeIdKeyReads: KeyReads[NodeId] = keyReads(NodeId.apply)
  implicit val nodeIdKeyWrites: KeyWrites[NodeId] = keyWrites(_.value)

  // --- 2. Sealed Enum Formats ---

  implicit val timelineLaneFormat: Format[TimelineLane] = Format(
    Reads.StringReads.flatMap { raw =>
      TimelineLane.parse(raw) match {
        case Some(v) => Reads.pure(v)
        case None => Reads.failed(ReadSideMessages.MsgInvalidTimelineLane)
      }
    },
    Writes(l => JsString(l.name))
  )

  implicit val splitMergeEdgeKindFormat: Format[SplitMergeEdgeKind] = Format(
    Reads.StringReads.flatMap { raw =>
      SplitMergeEdgeKind.parse(raw) match {
        case Some(v) => Reads.pure(v)
        case None => Reads.failed(ReadSideMessages.MsgInvalidSplitMergeEdgeKind)
      }
    },
    Writes(k => JsString(k.name))
  )

  // --- 3. Witness & Sub-DTO Macro Formats (inner before outer) ---

  implicit val activeAreaBatchMemberFormat: OFormat[ActiveAreaBatchMember] = Json.format[ActiveAreaBatchMember]
  implicit val activeAreaBatchWitnessFormat: OFormat[ActiveAreaBatchWitness] = Json.format[ActiveAreaBatchWitness]
  implicit val invariantWitnessStateFormat: OFormat[InvariantWitnessState] = Json.format[InvariantWitnessState]
  implicit val holdSummaryDtoFormat: OFormat[HoldSummaryDto] = Json.format[HoldSummaryDto]
  implicit val processBatchRowFormat: OFormat[ProcessBatchRow] = Json.format[ProcessBatchRow]
  implicit val nodeSummaryDtoFormat: OFormat[NodeSummaryDto] = Json.format[NodeSummaryDto]
  implicit val tokenAuditDtoFormat: OFormat[TokenAuditDto] = Json.format[TokenAuditDto]
  implicit val breakpointRuleDtoFormat: OFormat[BreakpointRuleDto] = Json.format[BreakpointRuleDto]
  implicit val areaQueuedBatchRowFormat: Format[AreaQueuedBatchRow] =
    validatedFormat(Json.format[AreaQueuedBatchRow], ReadSideMessages.MsgInvalidAreaQueuedBatchRow)(
      isValidAreaQueuedBatchRow
    )
  implicit val provenanceAnchorDtoFormat: OFormat[ProvenanceAnchorDto] = Json.format[ProvenanceAnchorDto]

  implicit val pendingBreakpointRowFormat: Format[PendingBreakpointRow] =
    validatedFormat(Json.format[PendingBreakpointRow], ReadSideMessages.MsgInvalidEscalationState)(r =>
      ReadSideConstants.ValidEscalationStates.contains(r.escalationState)
    )

  implicit val rotationBarrierDtoFormat: Format[RotationBarrierDto] =
    validatedFormat(Json.format[RotationBarrierDto], ReadSideMessages.MsgInvalidBarrierPhase)(b =>
      ReadSideConstants.ValidBarrierPhases.contains(b.phase)
    )

  implicit val equipmentUnitRowFormat: Format[EquipmentUnitRow] = {
    val base = Json.format[EquipmentUnitRow]
    val execChecked = base.filter(JsonValidationError(ReadSideMessages.MsgInvalidExecutionState))(u =>
      ReadSideConstants.ValidExecutionStates.contains(u.executionState)
    )
    val occChecked = execChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidOccupancyPhase))(u =>
      ReadSideConstants.ValidOccupancyPhases.contains(u.occupancyPhase)
    )
    val activeChecked = occChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidEquipmentActiveFields))(
      isValidEquipmentUnitActiveFields
    )
    val capChecked = activeChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidEquipmentCapabilities))(u =>
      u.capabilities.forall(ReadSideConstants.ValidLifecycleCapabilities.contains) &&
        u.capabilities.distinct.size == u.capabilities.size
    )
    Format(capChecked, base)
  }

  // --- 4. Core View Macro Formats (<= 22 fields direct; > 22 fields via compact sub-records + Json.format) ---

  implicit val controlPlaneViewFormat: OFormat[ControlPlaneView] = Json.format[ControlPlaneView]
  implicit val equipmentAreaViewFormat: Format[EquipmentAreaView] =
    validatedFormat(Json.format[EquipmentAreaView], ReadSideMessages.MsgInvalidMaintenanceMode)(a =>
      ReadSideConstants.ValidMaintenanceModes.contains(a.maintenanceMode)
    )
  implicit val timelineViewFormat: OFormat[TimelineView] = Json.format[TimelineView]
  implicit val splitMergeEdgeFormat: OFormat[SplitMergeEdge] = Json.format[SplitMergeEdge]

  implicit val invariantViolationViewFormat: Format[InvariantViolationView] =
    validatedFormat(Json.format[InvariantViolationView], ReadSideMessages.MsgInvalidViolationSeverity)(v =>
      v.severity == ReadSideConstants.FatalHaltSeverity
    )

  implicit val branchViewFormat: Format[BranchView] =
    validatedFormat(Json.format[BranchView], ReadSideMessages.MsgInvalidBranchStatus)(b =>
      ReadSideConstants.ValidBranchStatuses.contains(b.status)
    )

  implicit val custodyPartitionRowFormat: Format[CustodyPartitionRow] =
    validatedFormat(Json.format[CustodyPartitionRow], ReadSideMessages.MsgInvalidCustodyPartitionRow)(
      isValidCustodyPartitionRow
    )

  implicit val custodyEntryRowFormat: Format[CustodyEntryRow] = {
    val base = Json.format[CustodyEntryRow]
    val stateChecked = base.filter(JsonValidationError(ReadSideMessages.MsgInvalidCustodySlotState))(e =>
      CustodyReadSideConstants.ValidSlotStates.contains(e.slotState)
    )
    val dwellChecked = stateChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidDwellAlertLevel))(e =>
      CustodyReadSideConstants.ValidDwellAlertLevels.contains(e.dwellAlertLevel)
    )
    val pairChecked = dwellChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidCustodyEntryOptionPair))(
      isValidCustodyEntryOptionPair
    )
    val fieldsChecked =
      pairChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidCustodyEntryFields))(isValidCustodyEntryFields)
    Format(fieldsChecked, base)
  }

  implicit val custodyPoolViewFormat: Format[CustodyPoolView] = {
    val base = Json.format[CustodyPoolView]
    val kindChecked =
      base.filter(JsonValidationError(ReadSideMessages.MsgInvalidCustodyZoneKind))(isValidPoolZoneAndArea)
    val phaseChecked = kindChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidCustodyPoolPhase))(p =>
      CustodyReadSideConstants.ValidPoolPhases.contains(p.poolPhase)
    )
    val partChecked =
      phaseChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidCustodyPoolPartitions))(isValidPoolPartitions)
    val fieldsChecked =
      partChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidCustodyPoolFields))(isValidPoolFields)
    Format(fieldsChecked, base)
  }

  implicit val deliveryTransferViewFormat: Format[DeliveryTransferView] = {
    val base = Json.format[DeliveryTransferView]
    val stageChecked = base.filter(JsonValidationError(ReadSideMessages.MsgInvalidTransferStage))(t =>
      CustodyReadSideConstants.ValidTransferStages.contains(t.custodyStage)
    )
    val bindingChecked =
      stageChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidTransferDestBinding))(
        isValidTransferDestBindingPair
      )
    val verifChecked = bindingChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidTransferVerification))(t =>
      CustodyReadSideConstants.ValidTransferVerifications.contains(t.verificationStatus) &&
        isValidTransferStageBindingAndVerif(t)
    )
    val resChecked =
      verifChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidTransferResolution))(isValidTransferResolution)
    val fieldsChecked =
      resChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidTransferFields))(isValidTransferFields)
    Format(fieldsChecked, base)
  }

  implicit val custodyReBatchViewFormat: Format[CustodyReBatchView] = {
    val base = Json.format[CustodyReBatchView]
    val phaseChecked = base.filter(JsonValidationError(ReadSideMessages.MsgInvalidReBatchPhase))(r =>
      CustodyReadSideConstants.ValidReBatchPhases.contains(r.reBatchPhase)
    )
    val verifChecked = phaseChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidReBatchVerification))(r =>
      CustodyReadSideConstants.ValidReBatchVerifications.contains(r.verificationStatus) &&
        isValidReBatchPhaseAndVerif(r)
    )
    val resChecked =
      verifChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidReBatchResolution))(isValidReBatchResolution)
    val fieldsChecked =
      resChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidReBatchFields))(isValidReBatchFields)
    Format(fieldsChecked, base)
  }

  implicit val spatialConservationSummaryFormat: Format[SpatialConservationSummary] =
    validatedFormat(Json.format[SpatialConservationSummary], ReadSideMessages.MsgInvalidSpatialI11Status)(
      isValidSpatialConservationSummary
    )

  implicit val custodyPoolsQueryResponseFormat: OFormat[CustodyPoolsQueryResponse] =
    Json.format[CustodyPoolsQueryResponse]

  implicit val deliveryTransfersQueryResponseFormat: OFormat[DeliveryTransfersQueryResponse] =
    Json.format[DeliveryTransfersQueryResponse]

  // Scala 2.13 macro tuple limit is 22 fields: group WorkOrderView (36 fields) & LotView (24 fields)
  // into typed sub-records so every field still derives via Json.format with zero manual JSON key code.
  private final case class WoIdentityRecord(
      workOrderId: WorkOrderId,
      activationKey: String,
      paramFingerprint: String,
      parentActivationKey: Option[String],
      phase: String,
      terminalReceiptRef: Option[String],
      totalRegisteredItemsKnown: Boolean,
      totalRegisteredAmountKnown: Boolean
  )
  private final case class WoItemCounters(
      totalRegisteredItems: Long,
      scannedItems: Long,
      unscannedItems: Long,
      dispatchedItems: Long,
      businessRejectedItems: Long,
      completedItems: Long,
      failedItems: Long,
      uncertainHeldItems: Long,
      inFlightItems: Long,
      pendingBreakpointItems: Long
  )
  private final case class WoAmountCounters(
      totalRegisteredAmountMinor: Long,
      scannedAmountMinor: Long,
      unscannedAmountMinor: Long,
      dispatchedAmountMinor: Long,
      businessRejectedAmountMinor: Long,
      completedAmountMinor: Long,
      failedAmountMinor: Long,
      uncertainHeldAmountMinor: Long,
      inFlightAmountMinor: Long,
      pendingBreakpointAmountMinor: Long
  )
  private final case class WoConwipTail(
      conwipMaxInFlightItems: Long,
      conwipMaxInFlightBytes: Option[Long],
      conwipActiveWipBytes: Long,
      feederCursorSortKey: String,
      feederCursorEpoch: Long,
      feederBlockedBy: String,
      updatedAtMillis: Long,
      lastGlobalSeq: Long
  )
  private final case class WoViewEnvelope(
      identity: WoIdentityRecord,
      items: WoItemCounters,
      amounts: WoAmountCounters,
      conwip: WoConwipTail
  )
  private implicit val woIdentityRecordFormat: OFormat[WoIdentityRecord] = Json.format[WoIdentityRecord]
  private implicit val woItemCountersFormat: OFormat[WoItemCounters] = Json.format[WoItemCounters]
  private implicit val woAmountCountersFormat: OFormat[WoAmountCounters] = Json.format[WoAmountCounters]
  private implicit val woConwipTailFormat: OFormat[WoConwipTail] = Json.format[WoConwipTail]
  private implicit val woViewEnvelopeFormat: OFormat[WoViewEnvelope] = Json.format[WoViewEnvelope]

  implicit val workOrderViewFormat: Format[WorkOrderView] = {
    val mapped: Format[WorkOrderView] = woViewEnvelopeFormat.inmap(
      env =>
        WorkOrderView(
          env.identity.workOrderId,
          env.identity.activationKey,
          env.identity.paramFingerprint,
          env.identity.parentActivationKey,
          env.identity.phase,
          env.identity.terminalReceiptRef,
          env.items.totalRegisteredItems,
          env.items.scannedItems,
          env.items.unscannedItems,
          env.items.dispatchedItems,
          env.items.businessRejectedItems,
          env.items.completedItems,
          env.items.failedItems,
          env.items.uncertainHeldItems,
          env.items.inFlightItems,
          env.items.pendingBreakpointItems,
          env.amounts.totalRegisteredAmountMinor,
          env.amounts.scannedAmountMinor,
          env.amounts.unscannedAmountMinor,
          env.amounts.dispatchedAmountMinor,
          env.amounts.businessRejectedAmountMinor,
          env.amounts.completedAmountMinor,
          env.amounts.failedAmountMinor,
          env.amounts.uncertainHeldAmountMinor,
          env.amounts.inFlightAmountMinor,
          env.amounts.pendingBreakpointAmountMinor,
          env.conwip.conwipMaxInFlightItems,
          env.conwip.conwipMaxInFlightBytes,
          env.conwip.conwipActiveWipBytes,
          env.conwip.feederCursorSortKey,
          env.conwip.feederCursorEpoch,
          env.conwip.feederBlockedBy,
          env.conwip.updatedAtMillis,
          env.conwip.lastGlobalSeq,
          env.identity.totalRegisteredItemsKnown,
          env.identity.totalRegisteredAmountKnown
        ),
      v =>
        WoViewEnvelope(
          WoIdentityRecord(
            v.workOrderId,
            v.activationKey,
            v.paramFingerprint,
            v.parentActivationKey,
            v.phase,
            v.terminalReceiptRef,
            v.totalRegisteredItemsKnown,
            v.totalRegisteredAmountKnown
          ),
          WoItemCounters(
            v.totalRegisteredItems,
            v.scannedItems,
            v.unscannedItems,
            v.dispatchedItems,
            v.businessRejectedItems,
            v.completedItems,
            v.failedItems,
            v.uncertainHeldItems,
            v.inFlightItems,
            v.pendingBreakpointItems
          ),
          WoAmountCounters(
            v.totalRegisteredAmountMinor,
            v.scannedAmountMinor,
            v.unscannedAmountMinor,
            v.dispatchedAmountMinor,
            v.businessRejectedAmountMinor,
            v.completedAmountMinor,
            v.failedAmountMinor,
            v.uncertainHeldAmountMinor,
            v.inFlightAmountMinor,
            v.pendingBreakpointAmountMinor
          ),
          WoConwipTail(
            v.conwipMaxInFlightItems,
            v.conwipMaxInFlightBytes,
            v.conwipActiveWipBytes,
            v.feederCursorSortKey,
            v.feederCursorEpoch,
            v.feederBlockedBy,
            v.updatedAtMillis,
            v.lastGlobalSeq
          )
        )
    )
    val phaseChecked = mapped.filter(JsonValidationError(ReadSideMessages.MsgInvalidWorkOrderPhase))(v =>
      ReadSideConstants.ValidWorkOrderPhases.contains(v.phase)
    )
    val blockedChecked = phaseChecked.filter(JsonValidationError(ReadSideMessages.MsgInvalidFeederBlockedBy))(v =>
      ReadSideConstants.ValidFeederBlockedBy.contains(v.feederBlockedBy)
    )
    Format(blockedChecked, mapped)
  }

  private final case class LotCountersRecord(
      totalItems: Long,
      totalAmountMinor: Long,
      completedItems: Long,
      failedItems: Long,
      uncertainItems: Long,
      inFlightItems: Long,
      pendingBreakpointItems: Long,
      completedAmountMinor: Long,
      failedAmountMinor: Long,
      uncertainAmountMinor: Long,
      inFlightAmountMinor: Long,
      pendingBreakpointAmountMinor: Long
  )
  private final case class LotViewEnvelope(
      workOrderId: WorkOrderId,
      originalLotId: OriginalLotId,
      lotId: LotId,
      lotPhase: String,
      counters: LotCountersRecord,
      awaitingToken: Boolean,
      activeHolds: Vector[HoldSummaryDto],
      activeNodes: Set[NodeId],
      activeProcessBatches: Vector[ProcessBatchRow],
      pendingBreakpoints: Vector[PendingBreakpointRow],
      historySummary: Map[NodeId, NodeSummaryDto],
      updatedAtMillis: Long,
      lastGlobalSeq: Long
  )
  private implicit val lotCountersRecordFormat: OFormat[LotCountersRecord] = Json.format[LotCountersRecord]
  private implicit val lotViewEnvelopeFormat: OFormat[LotViewEnvelope] = Json.format[LotViewEnvelope]

  implicit val lotViewFormat: Format[LotView] = {
    val mapped: Format[LotView] = lotViewEnvelopeFormat.inmap(
      e =>
        LotView(
          e.workOrderId,
          e.originalLotId,
          e.lotId,
          e.lotPhase,
          e.counters.totalItems,
          e.counters.totalAmountMinor,
          e.counters.completedItems,
          e.counters.failedItems,
          e.counters.uncertainItems,
          e.counters.inFlightItems,
          e.counters.pendingBreakpointItems,
          e.counters.completedAmountMinor,
          e.counters.failedAmountMinor,
          e.counters.uncertainAmountMinor,
          e.counters.inFlightAmountMinor,
          e.counters.pendingBreakpointAmountMinor,
          e.awaitingToken,
          e.activeHolds,
          e.activeNodes,
          e.activeProcessBatches,
          e.pendingBreakpoints,
          e.historySummary,
          e.updatedAtMillis,
          e.lastGlobalSeq
        ),
      v =>
        LotViewEnvelope(
          v.workOrderId,
          v.originalLotId,
          v.lotId,
          v.lotPhase,
          LotCountersRecord(
            v.totalItems,
            v.totalAmountMinor,
            v.completedItems,
            v.failedItems,
            v.uncertainItems,
            v.inFlightItems,
            v.pendingBreakpointItems,
            v.completedAmountMinor,
            v.failedAmountMinor,
            v.uncertainAmountMinor,
            v.inFlightAmountMinor,
            v.pendingBreakpointAmountMinor
          ),
          v.awaitingToken,
          v.activeHolds,
          v.activeNodes,
          v.activeProcessBatches,
          v.pendingBreakpoints,
          v.historySummary,
          v.updatedAtMillis,
          v.lastGlobalSeq
        )
    )
    Format(
      mapped.filter(JsonValidationError(ReadSideMessages.MsgInvalidLotPhase))(v =>
        ReadSideConstants.ValidLotPhases.contains(v.lotPhase)
      ),
      mapped
    )
  }
}

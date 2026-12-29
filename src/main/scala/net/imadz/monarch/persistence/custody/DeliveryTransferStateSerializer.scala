package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.proto._

/** Pure Protobuf state & shared-record codec helpers for `DeliveryTransferSerializer` (`R-22`, `R-34`: fail-closed on
  * unknown schema versions, unknown enum codes, blank IDs/audit strings, cross-stage invariant violations, and dirty
  * `Uninitialized`/terminal snapshots).
  */
private[custody] object DeliveryTransferStateSerializer {
  import DeliveryTransferState._

  val CurrentSchemaVersion: Int = 1

  private val StageUninitialized: Int = 1
  private val StagePlanned: Int = 2
  private val StageAcquiring: Int = 3
  private val StageInTransit: Int = 4
  private val StageDepositing: Int = 5
  private val StageDelivered: Int = 6
  private val StageAbortedAtSource: Int = 7

  private val BindingUnbound: Int = 1
  private val BindingReserved: Int = 2

  private val VerClear: Int = 1
  private val VerRequired: Int = 2

  private val TermDepositConfirmed: Int = 1
  private val TermPlannedAborted: Int = 2
  private val TermVerificationResolved: Int = 3

  private val ResConfirmedDelivered: Int = 1
  private val ResConfirmedReturnedToSource: Int = 2

  val EpochClearAcquireOrTransit: Long = 1L
  val EpochFaultAcquireOrClearDeposit: Long = 2L
  val EpochFaultDeposit: Long = 3L
  private val ValidDeliveredEpochs: Set[Long] = Set(EpochFaultAcquireOrClearDeposit, EpochFaultDeposit)
  private val ValidAbortedEpochs: Set[Long] = Set(0L, EpochFaultAcquireOrClearDeposit, EpochFaultDeposit)

  def stateToProto(state: DeliveryTransferState): DeliveryTransferStatePO = state match {
    case Uninitialized(tId) =>
      DeliveryTransferStatePO(
        schemaVersion = CurrentSchemaVersion,
        transferId = tId.value,
        custodyStage = StageUninitialized,
        destBinding = BindingUnbound,
        verificationStatus = VerClear
      )
    case p: Planned =>
      DeliveryTransferStatePO(
        schemaVersion = CurrentSchemaVersion,
        transferId = p.info.transferId.value,
        custodyStage = StagePlanned,
        destBinding = BindingReserved,
        verificationStatus = VerClear,
        planInfo = Some(planInfoToProto(p.info)),
        activeReservation = Some(reservationToProto(p.destination)),
        updatedAtMillis = p.updatedAtMillis
      )
    case acq: Acquiring =>
      DeliveryTransferStatePO(
        schemaVersion = CurrentSchemaVersion,
        transferId = acq.info.transferId.value,
        custodyStage = StageAcquiring,
        destBinding = BindingReserved,
        verificationStatus = verificationToCode(acq.verification),
        planInfo = Some(planInfoToProto(acq.info)),
        activeReservation = Some(reservationToProto(acq.destination)),
        faultDetail = acq.verification.faultDetailOpt.map(faultToProto),
        attemptEpoch = acq.attemptEpoch,
        divertCount = 0L,
        updatedAtMillis = acq.updatedAtMillis
      )
    case tr: InTransit =>
      inTransitToProto(tr)
    case dep: Depositing =>
      DeliveryTransferStatePO(
        schemaVersion = CurrentSchemaVersion,
        transferId = dep.info.transferId.value,
        custodyStage = StageDepositing,
        destBinding = BindingReserved,
        verificationStatus = verificationToCode(dep.verification),
        planInfo = Some(planInfoToProto(dep.info)),
        activeReservation = Some(reservationToProto(dep.destination)),
        custodyKey = Some(dep.custodyKey.value),
        faultDetail = dep.verification.faultDetailOpt.map(faultToProto),
        attemptEpoch = dep.attemptEpoch,
        divertCount = dep.divertCount,
        updatedAtMillis = dep.updatedAtMillis
      )
    case del: Delivered =>
      terminalToProto(StageDelivered, del)
    case ab: AbortedAtSource =>
      terminalToProto(StageAbortedAtSource, ab)
  }

  private def inTransitToProto(tr: InTransit): DeliveryTransferStatePO = {
    val (bindCode, activeRes, lastLoc, unbReason, unbAt) = tr.destBinding match {
      case TransferDestBinding.Reserved(res) =>
        (BindingReserved, Some(reservationToProto(res)), None, None, None)
      case TransferDestBinding.Unbound(loc, reason, atMs) =>
        (BindingUnbound, None, Some(loc.value), Some(reason), Some(atMs))
    }
    DeliveryTransferStatePO(
      schemaVersion = CurrentSchemaVersion,
      transferId = tr.info.transferId.value,
      custodyStage = StageInTransit,
      destBinding = bindCode,
      verificationStatus = verificationToCode(tr.verification),
      planInfo = Some(planInfoToProto(tr.info)),
      activeReservation = activeRes,
      lastDestLocation = lastLoc,
      unboundReason = unbReason,
      unboundAtMillis = unbAt,
      faultDetail = tr.verification.faultDetailOpt.map(faultToProto),
      attemptEpoch = tr.attemptEpoch,
      divertCount = tr.divertCount,
      updatedAtMillis = tr.updatedAtMillis
    )
  }

  private def terminalToProto(stageCode: Int, term: TerminalTransferState): DeliveryTransferStatePO =
    DeliveryTransferStatePO(
      schemaVersion = CurrentSchemaVersion,
      transferId = term.info.transferId.value,
      custodyStage = stageCode,
      destBinding = BindingUnbound,
      verificationStatus = VerClear,
      planInfo = Some(planInfoToProto(term.info)),
      lastDestLocation = Some(term.finalDestLocation.value),
      attemptEpoch = term.attemptEpoch,
      divertCount = term.divertCount,
      terminalRecord = Some(terminalRecordToProto(term.completion)),
      updatedAtMillis = term.updatedAtMillis
    )

  def stateFromProto(po: DeliveryTransferStatePO): DeliveryTransferState = {
    requireSchema(po.schemaVersion)
    val tId = TransferId(requireNonBlank(po.transferId, "transfer_id"))
    po.custodyStage match {
      case StageUninitialized => decodeUninitialized(tId, po)
      case StagePlanned => decodePlanned(tId, po)
      case StageAcquiring => decodeAcquiring(tId, po)
      case StageInTransit => decodeInTransit(tId, po)
      case StageDepositing => decodeDepositing(tId, po)
      case StageDelivered => decodeDelivered(tId, po)
      case StageAbortedAtSource => decodeAbortedAtSource(tId, po)
      case other => failProto(s"Unknown delivery transfer custody_stage code: $other")
    }
  }

  private def decodeUninitialized(tId: TransferId, po: DeliveryTransferStatePO): Uninitialized = {
    val dirty = Vector(
      po.destBinding != BindingUnbound,
      po.verificationStatus != VerClear,
      po.planInfo.isDefined,
      po.activeReservation.isDefined,
      po.lastDestLocation.isDefined,
      po.unboundReason.isDefined,
      po.unboundAtMillis.isDefined,
      po.custodyKey.isDefined,
      po.faultDetail.isDefined,
      po.terminalRecord.isDefined,
      po.attemptEpoch != 0L,
      po.divertCount != 0L,
      po.updatedAtMillis != 0L
    )
    if (dirty.exists(identity)) failProto("uninitialized delivery transfer snapshot cannot carry state fields")
    Uninitialized(tId)
  }

  private def decodePlanned(tId: TransferId, po: DeliveryTransferStatePO): Planned = {
    requireEqualInt(po.destBinding, BindingReserved, "Planned requires Reserved dest_binding")
    requireEqualInt(po.verificationStatus, VerClear, "Planned requires Clear verification_status")
    requireZeroLong(po.attemptEpoch, "Planned attempt_epoch")
    requireZeroLong(po.divertCount, "Planned divert_count")
    requireAbsent(po.lastDestLocation, "last_dest_location")
    requireAbsent(po.unboundReason, "unbound_reason")
    requireAbsent(po.unboundAtMillis, "unbound_at_millis")
    requireAbsent(po.custodyKey, "custody_key")
    requireAbsent(po.faultDetail, "fault_detail")
    requireAbsent(po.terminalRecord, "terminal_record")
    val info = decodePlanInfoFor(tId, po.planInfo)
    val res = decodeReservationFor(info.sourceLocation, po.activeReservation, Some(info.plannedAtMillis))
    Planned(info, res, po.updatedAtMillis)
  }

  private def decodeAcquiring(tId: TransferId, po: DeliveryTransferStatePO): Acquiring = {
    requireEqualInt(po.destBinding, BindingReserved, "Acquiring requires Reserved dest_binding")
    requireZeroLong(po.divertCount, "Acquiring divert_count")
    requireAbsent(po.lastDestLocation, "last_dest_location")
    requireAbsent(po.unboundReason, "unbound_reason")
    requireAbsent(po.unboundAtMillis, "unbound_at_millis")
    requireAbsent(po.custodyKey, "custody_key")
    requireAbsent(po.terminalRecord, "terminal_record")
    val info = decodePlanInfoFor(tId, po.planInfo)
    val res = decodeReservationFor(info.sourceLocation, po.activeReservation, Some(info.plannedAtMillis))
    val ver = decodeVerification(po.verificationStatus, po.faultDetail)
    val expectedEpoch = if (ver.isClear) EpochClearAcquireOrTransit else EpochFaultAcquireOrClearDeposit
    requireEqualLong(po.attemptEpoch, expectedEpoch, "Acquiring attempt_epoch mismatch")
    Acquiring(info, res, ver, po.attemptEpoch, po.updatedAtMillis)
  }

  private def decodeInTransit(tId: TransferId, po: DeliveryTransferStatePO): InTransit = {
    requireAbsent(po.custodyKey, "custody_key")
    requireAbsent(po.terminalRecord, "terminal_record")
    if (po.divertCount < 0L) failProto("negative divert_count in InTransit snapshot")
    val info = decodePlanInfoFor(tId, po.planInfo)
    val ver = decodeVerification(po.verificationStatus, po.faultDetail)
    val expectedEpoch = if (ver.isClear) EpochClearAcquireOrTransit else EpochFaultAcquireOrClearDeposit
    requireEqualLong(po.attemptEpoch, expectedEpoch, "InTransit attempt_epoch mismatch")
    val binding = decodeInTransitBinding(info, po)
    InTransit(info, binding, ver, po.attemptEpoch, po.divertCount, po.updatedAtMillis)
  }

  private def decodeInTransitBinding(
      info: TransferPlanInfo,
      po: DeliveryTransferStatePO
  ): TransferDestBinding = po.destBinding match {
    case BindingReserved =>
      requireAbsent(po.lastDestLocation, "last_dest_location")
      requireAbsent(po.unboundReason, "unbound_reason")
      requireAbsent(po.unboundAtMillis, "unbound_at_millis")
      val minLeaseOpt = if (po.divertCount == 0L) Some(info.plannedAtMillis) else None
      TransferDestBinding.Reserved(decodeReservationFor(info.sourceLocation, po.activeReservation, minLeaseOpt))
    case BindingUnbound =>
      requireAbsent(po.activeReservation, "active_reservation")
      val loc = CustodyLocationRef(
        requireNonBlank(requireOpt(po.lastDestLocation, "last_dest_location"), "last_dest_location")
      )
      requireDistinctLocations(info.sourceLocation, loc)
      val reason = requireNonBlank(requireOpt(po.unboundReason, "unbound_reason"), "unbound_reason")
      val atMs = requireOpt(po.unboundAtMillis, "unbound_at_millis")
      TransferDestBinding.Unbound(loc, reason, atMs)
    case other =>
      failProto(s"Unknown delivery transfer dest_binding code: $other")
  }

  private def decodeDepositing(tId: TransferId, po: DeliveryTransferStatePO): Depositing = {
    requireEqualInt(po.destBinding, BindingReserved, "Depositing requires Reserved dest_binding")
    requireAbsent(po.lastDestLocation, "last_dest_location")
    requireAbsent(po.unboundReason, "unbound_reason")
    requireAbsent(po.unboundAtMillis, "unbound_at_millis")
    requireAbsent(po.terminalRecord, "terminal_record")
    if (po.divertCount < 0L) failProto("negative divert_count in Depositing snapshot")
    val info = decodePlanInfoFor(tId, po.planInfo)
    val minLeaseOpt = if (po.divertCount == 0L) Some(info.plannedAtMillis) else None
    val res = decodeReservationFor(info.sourceLocation, po.activeReservation, minLeaseOpt)
    val key = CustodyKey(requireNonBlank(requireOpt(po.custodyKey, "custody_key"), "custody_key"))
    val ver = decodeVerification(po.verificationStatus, po.faultDetail)
    val expectedEpoch = if (ver.isClear) EpochFaultAcquireOrClearDeposit else EpochFaultDeposit
    requireEqualLong(po.attemptEpoch, expectedEpoch, "Depositing attempt_epoch mismatch")
    Depositing(info, res, key, ver, po.attemptEpoch, po.divertCount, po.updatedAtMillis)
  }

  private def decodeDelivered(tId: TransferId, po: DeliveryTransferStatePO): Delivered = {
    val (info, loc, rec) = decodeTerminalCommon(tId, po)
    if (!ValidDeliveredEpochs.contains(po.attemptEpoch)) {
      failProto(s"invalid Delivered attempt_epoch: ${po.attemptEpoch}")
    }
    validateDeliveredRecord(rec, po.attemptEpoch)
    Delivered(info, loc, po.attemptEpoch, po.divertCount, rec, po.updatedAtMillis)
  }

  private def validateDeliveredRecord(rec: TransferTerminalRecord, attemptEpoch: Long): Unit = rec match {
    case _: TransferTerminalRecord.DeliveredByDeposit =>
      if (attemptEpoch != EpochFaultAcquireOrClearDeposit) {
        failProto(s"DeliveredByDeposit requires attempt_epoch == $EpochFaultAcquireOrClearDeposit")
      }
    case r: TransferTerminalRecord.ResolvedByVerification =>
      r.resolution match {
        case TransferVerificationResolution.ConfirmedDelivered => ()
        case TransferVerificationResolution.ConfirmedReturnedToSource =>
          failProto("Delivered snapshot terminal_record must be DeliveredByDeposit or ConfirmedDelivered")
      }
    case _: TransferTerminalRecord.AbortedBeforeUnload =>
      failProto("Delivered snapshot terminal_record must be DeliveredByDeposit or ConfirmedDelivered")
  }

  private def decodeAbortedAtSource(tId: TransferId, po: DeliveryTransferStatePO): AbortedAtSource = {
    val (info, loc, rec) = decodeTerminalCommon(tId, po)
    if (!ValidAbortedEpochs.contains(po.attemptEpoch)) {
      failProto(s"invalid AbortedAtSource attempt_epoch: ${po.attemptEpoch}")
    }
    validateAbortedRecord(rec, po.attemptEpoch, po.divertCount)
    AbortedAtSource(info, loc, po.attemptEpoch, po.divertCount, rec, po.updatedAtMillis)
  }

  private def validateAbortedRecord(rec: TransferTerminalRecord, attemptEpoch: Long, divertCount: Long): Unit =
    rec match {
      case _: TransferTerminalRecord.AbortedBeforeUnload =>
        if (attemptEpoch != 0L || divertCount != 0L) {
          failProto("AbortedAtSource AbortedBeforeUnload requires epoch 0 and divert_count 0")
        }
      case r: TransferTerminalRecord.ResolvedByVerification =>
        r.resolution match {
          case TransferVerificationResolution.ConfirmedReturnedToSource if attemptEpoch > 0L => ()
          case TransferVerificationResolution.ConfirmedReturnedToSource |
              TransferVerificationResolution.ConfirmedDelivered =>
            failProto("AbortedAtSource snapshot terminal_record inconsistent with attempt_epoch")
        }
      case _: TransferTerminalRecord.DeliveredByDeposit =>
        failProto("AbortedAtSource snapshot terminal_record inconsistent with attempt_epoch")
    }

  private def decodeTerminalCommon(
      tId: TransferId,
      po: DeliveryTransferStatePO
  ): (TransferPlanInfo, CustodyLocationRef, TransferTerminalRecord) = {
    requireEqualInt(po.destBinding, BindingUnbound, "Terminal stage requires Unbound dest_binding")
    requireEqualInt(po.verificationStatus, VerClear, "Terminal stage requires Clear verification_status")
    requireAbsent(po.activeReservation, "active_reservation")
    requireAbsent(po.unboundReason, "unbound_reason")
    requireAbsent(po.unboundAtMillis, "unbound_at_millis")
    requireAbsent(po.custodyKey, "custody_key")
    requireAbsent(po.faultDetail, "fault_detail")
    if (po.divertCount < 0L) failProto("negative divert_count in terminal snapshot")
    val info = decodePlanInfoFor(tId, po.planInfo)
    val loc = CustodyLocationRef(
      requireNonBlank(requireOpt(po.lastDestLocation, "last_dest_location"), "last_dest_location")
    )
    requireDistinctLocations(info.sourceLocation, loc)
    val rec = terminalRecordFromProto(requireOpt(po.terminalRecord, "terminal_record"))
    (info, loc, rec)
  }

  private def planInfoToProto(info: TransferPlanInfo): TransferPlanInfoPO =
    TransferPlanInfoPO(
      transferId = info.transferId.value,
      processBatchId = info.processBatchId.value,
      workOrderId = info.workOrderId.value,
      lotId = info.lotId.value,
      itemCount = info.itemCount,
      amountMinor = info.amountMinor,
      sourceLocation = info.sourceLocation.value,
      conveyanceUnitId = info.conveyanceUnitId.map(_.value),
      plannedAtMillis = info.plannedAtMillis
    )

  private def decodePlanInfoFor(expectedId: TransferId, opt: Option[TransferPlanInfoPO]): TransferPlanInfo = {
    val p = requireOpt(opt, "plan_info")
    val infoId = TransferId(requireNonBlank(p.transferId, "plan_info.transfer_id"))
    if (infoId != expectedId) failProto("plan_info.transfer_id mismatch with snapshot transfer_id")
    if (p.itemCount < 1L) failProto("plan_info.item_count must be >= 1")
    if (p.amountMinor < 0L) failProto("plan_info.amount_minor must be >= 0")
    TransferPlanInfo(
      transferId = infoId,
      processBatchId = ProcessBatchId(requireNonBlank(p.processBatchId, "plan_info.process_batch_id")),
      workOrderId = WorkOrderId(requireNonBlank(p.workOrderId, "plan_info.work_order_id")),
      lotId = LotId(requireNonBlank(p.lotId, "plan_info.lot_id")),
      itemCount = p.itemCount,
      amountMinor = p.amountMinor,
      sourceLocation = CustodyLocationRef(requireNonBlank(p.sourceLocation, "plan_info.source_location")),
      conveyanceUnitId =
        p.conveyanceUnitId.map(u => ConveyanceUnitId(requireNonBlank(u, "plan_info.conveyance_unit_id"))),
      plannedAtMillis = p.plannedAtMillis
    )
  }

  private def reservationToProto(r: DestinationReservation): DestinationReservationPO =
    DestinationReservationPO(r.destLocation.value, r.reservationId.value, r.leaseExpiresAtMillis)

  private def decodeReservationFor(
      sourceLocation: CustodyLocationRef,
      opt: Option[DestinationReservationPO],
      minExclusiveExpiresAtMillis: Option[Long]
  ): DestinationReservation = {
    val p = requireOpt(opt, "active_reservation")
    val dst = CustodyLocationRef(requireNonBlank(p.destLocation, "active_reservation.dest_location"))
    requireDistinctLocations(sourceLocation, dst)
    if (p.leaseExpiresAtMillis <= 0L) failProto("active_reservation.lease_expires_at_millis must be > 0")
    minExclusiveExpiresAtMillis.foreach { minAt =>
      if (p.leaseExpiresAtMillis <= minAt) {
        failProto("active_reservation.lease_expires_at_millis must be > planned_at_millis")
      }
    }
    DestinationReservation(
      destLocation = dst,
      reservationId = CustodyReservationId(requireNonBlank(p.reservationId, "active_reservation.reservation_id")),
      leaseExpiresAtMillis = p.leaseExpiresAtMillis
    )
  }

  private def verificationToCode(v: TransferVerificationState): Int = v match {
    case TransferVerificationState.Clear => VerClear
    case _: TransferVerificationState.VerificationRequired => VerRequired
  }

  private def decodeVerification(code: Int, detailOpt: Option[TransferFaultDetailPO]): TransferVerificationState =
    (code, detailOpt) match {
      case (VerClear, None) =>
        TransferVerificationState.Clear
      case (VerRequired, Some(d)) =>
        TransferVerificationState.VerificationRequired(
          TransferFaultDetail(requireNonBlank(d.reason, "fault_detail.reason"), d.recordedAtMillis)
        )
      case _ =>
        failProto("inconsistent verification_status and fault_detail in delivery transfer snapshot")
    }

  private def faultToProto(f: TransferFaultDetail): TransferFaultDetailPO =
    TransferFaultDetailPO(f.reason, f.recordedAtMillis)

  private def terminalRecordToProto(rec: TransferTerminalRecord): TransferTerminalRecordPO = rec match {
    case TransferTerminalRecord.DeliveredByDeposit(receipt, atMs) =>
      TransferTerminalRecordPO(
        kind = TermDepositConfirmed,
        reason = "",
        depositReceiptId = Some(receipt),
        completedAtMillis = atMs
      )
    case TransferTerminalRecord.AbortedBeforeUnload(reason, atMs) =>
      TransferTerminalRecordPO(
        kind = TermPlannedAborted,
        reason = reason,
        completedAtMillis = atMs
      )
    case TransferTerminalRecord.ResolvedByVerification(opId, reason, res, atMs) =>
      TransferTerminalRecordPO(
        kind = TermVerificationResolved,
        reason = reason,
        operatorId = Some(opId),
        verificationResolution = Some(resolutionToCode(res)),
        completedAtMillis = atMs
      )
  }

  private def terminalRecordFromProto(p: TransferTerminalRecordPO): TransferTerminalRecord = p.kind match {
    case TermDepositConfirmed =>
      if (p.reason.nonEmpty) failProto("unexpected terminal_record.reason on DeliveredByDeposit")
      requireAbsent(p.operatorId, "terminal_record.operator_id")
      requireAbsent(p.verificationResolution, "terminal_record.verification_resolution")
      val receipt =
        requireNonBlank(requireOpt(p.depositReceiptId, "terminal_record.deposit_receipt_id"), "deposit_receipt_id")
      TransferTerminalRecord.DeliveredByDeposit(receipt, p.completedAtMillis)
    case TermPlannedAborted =>
      requireAbsent(p.operatorId, "terminal_record.operator_id")
      requireAbsent(p.depositReceiptId, "terminal_record.deposit_receipt_id")
      requireAbsent(p.verificationResolution, "terminal_record.verification_resolution")
      TransferTerminalRecord.AbortedBeforeUnload(
        requireNonBlank(p.reason, "terminal_record.reason"),
        p.completedAtMillis
      )
    case TermVerificationResolved =>
      requireAbsent(p.depositReceiptId, "terminal_record.deposit_receipt_id")
      val opId = requireNonBlank(requireOpt(p.operatorId, "terminal_record.operator_id"), "terminal_record.operator_id")
      val reason = requireNonBlank(p.reason, "terminal_record.reason")
      val res = resolutionFromCode(requireOpt(p.verificationResolution, "terminal_record.verification_resolution"))
      TransferTerminalRecord.ResolvedByVerification(opId, reason, res, p.completedAtMillis)
    case other =>
      failProto(s"Unknown terminal_record.kind code: $other")
  }

  def resolutionToCode(res: TransferVerificationResolution): Int = res match {
    case TransferVerificationResolution.ConfirmedDelivered => ResConfirmedDelivered
    case TransferVerificationResolution.ConfirmedReturnedToSource => ResConfirmedReturnedToSource
  }

  def resolutionFromCode(code: Int): TransferVerificationResolution = code match {
    case ResConfirmedDelivered => TransferVerificationResolution.ConfirmedDelivered
    case ResConfirmedReturnedToSource => TransferVerificationResolution.ConfirmedReturnedToSource
    case other => failProto(s"Unknown TransferVerificationResolution code: $other")
  }

  def requireSchema(version: Int): Unit =
    if (version != CurrentSchemaVersion) failProto(s"Unsupported delivery transfer schema version: $version")

  def requireOpt[A](opt: Option[A], field: String): A =
    opt.getOrElse(failProto(s"Missing required delivery transfer protobuf field: $field"))

  def requireNonBlank(value: String, field: String): String = {
    if (value.trim.isEmpty) failProto(s"blank $field in delivery transfer payload")
    value
  }

  def requireDistinctLocations(src: CustodyLocationRef, dst: CustodyLocationRef): Unit =
    if (src.value.trim == dst.value.trim) failProto("source_location and dest_location must be distinct")

  private def requireAbsent[A](opt: Option[A], field: String): Unit =
    if (opt.isDefined) failProto(s"unexpected field $field present in delivery transfer snapshot")

  private def requireEqualInt(actual: Int, expected: Int, msg: String): Unit =
    if (actual != expected) failProto(s"$msg (actual=$actual expected=$expected)")

  def requireEqualLong(actual: Long, expected: Long, msg: String): Unit =
    if (actual != expected) failProto(s"$msg (actual=$actual expected=$expected)")

  private def requireZeroLong(actual: Long, field: String): Unit =
    if (actual != 0L) failProto(s"$field must be 0 (actual=$actual)")

  // scalafix:off DisableSyntax.throw
  def failProto(message: String): Nothing =
    throw new IllegalArgumentException(message)
  // scalafix:on DisableSyntax.throw
}

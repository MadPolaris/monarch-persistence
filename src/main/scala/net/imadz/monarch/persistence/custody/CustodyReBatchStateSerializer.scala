package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.proto._

/** Pure Protobuf state & shared-record codec helpers for `CustodyReBatchSerializer` (`R-22`, `R-34`: fail-closed on
  * unknown schema versions, unknown enum codes, blank IDs/audit strings, same-WorkOrder/lotId-preservation violations,
  * dual-dimension conservation mismatches, and dirty `Uninitialized`/terminal snapshots).
  */
private[custody] object CustodyReBatchStateSerializer {
  import CustodyReBatchState._

  val CurrentSchemaVersion: Int = 1

  private val PhaseUninitialized: Int = 1
  private val PhaseLockingSources: Int = 2
  private val PhaseCommittingLineage: Int = 3
  private val PhaseMaterializingTargets: Int = 4
  private val PhaseCompensatingLocks: Int = 5
  private val PhaseCompleted: Int = 6
  private val PhaseAborted: Int = 7

  private val VerClear: Int = 1
  private val VerRequired: Int = 2

  private val TermCompletedByMaterialization: Int = 1
  private val TermAbortedOnLockFailure: Int = 2
  private val TermAbortedAfterCompensation: Int = 3
  private val TermResolvedByVerification: Int = 4

  private val ResConfirmedCompleted: Int = 1
  private val ResConfirmedAborted: Int = 2

  def stateToProto(state: CustodyReBatchState): CustodyReBatchStatePO = state match {
    case Uninitialized(rbId) =>
      CustodyReBatchStatePO(
        schemaVersion = CurrentSchemaVersion,
        rebatchId = rbId.value,
        rebatchPhase = PhaseUninitialized,
        verificationStatus = VerClear
      )
    case lock: LockingSources =>
      CustodyReBatchStatePO(
        schemaVersion = CurrentSchemaVersion,
        rebatchId = lock.info.reBatchId.value,
        rebatchPhase = PhaseLockingSources,
        verificationStatus = VerClear,
        planInfo = Some(planInfoToProto(lock.info)),
        updatedAtMillis = lock.updatedAtMillis
      )
    case lin: CommittingLineage =>
      CustodyReBatchStatePO(
        schemaVersion = CurrentSchemaVersion,
        rebatchId = lin.info.reBatchId.value,
        rebatchPhase = PhaseCommittingLineage,
        verificationStatus = verificationToCode(lin.verification),
        planInfo = Some(planInfoToProto(lin.info)),
        faultDetail = lin.verification.faultDetailOpt.map(faultToProto),
        updatedAtMillis = lin.updatedAtMillis
      )
    case mat: MaterializingTargets =>
      CustodyReBatchStatePO(
        schemaVersion = CurrentSchemaVersion,
        rebatchId = mat.info.reBatchId.value,
        rebatchPhase = PhaseMaterializingTargets,
        verificationStatus = verificationToCode(mat.verification),
        planInfo = Some(planInfoToProto(mat.info)),
        lineageReceiptId = Some(mat.lineageReceiptId),
        faultDetail = mat.verification.faultDetailOpt.map(faultToProto),
        updatedAtMillis = mat.updatedAtMillis
      )
    case comp: CompensatingLocks =>
      CustodyReBatchStatePO(
        schemaVersion = CurrentSchemaVersion,
        rebatchId = comp.info.reBatchId.value,
        rebatchPhase = PhaseCompensatingLocks,
        verificationStatus = verificationToCode(comp.verification),
        planInfo = Some(planInfoToProto(comp.info)),
        lockFailureReason = Some(comp.lockFailureReason),
        faultDetail = comp.verification.faultDetailOpt.map(faultToProto),
        updatedAtMillis = comp.updatedAtMillis
      )
    case done: Completed =>
      terminalToProto(PhaseCompleted, done)
    case ab: Aborted =>
      terminalToProto(PhaseAborted, ab)
  }

  private def terminalToProto(phaseCode: Int, term: TerminalReBatchState): CustodyReBatchStatePO =
    CustodyReBatchStatePO(
      schemaVersion = CurrentSchemaVersion,
      rebatchId = term.info.reBatchId.value,
      rebatchPhase = phaseCode,
      verificationStatus = VerClear,
      planInfo = Some(planInfoToProto(term.info)),
      lineageReceiptId = term.lineageReceiptId,
      lockFailureReason = term.lockFailureReason,
      targetItemsTotal = term.targetItemsTotal,
      targetAmountMinorTotal = term.targetAmountMinorTotal,
      terminalRecord = Some(terminalRecordToProto(term.completion)),
      updatedAtMillis = term.updatedAtMillis
    )

  def stateFromProto(po: CustodyReBatchStatePO): CustodyReBatchState = {
    requireSchema(po.schemaVersion)
    val rbId = ReBatchId(requireNonBlank(po.rebatchId, "rebatch_id"))
    po.rebatchPhase match {
      case PhaseUninitialized => decodeUninitialized(rbId, po)
      case PhaseLockingSources => decodeLockingSources(rbId, po)
      case PhaseCommittingLineage => decodeCommittingLineage(rbId, po)
      case PhaseMaterializingTargets => decodeMaterializingTargets(rbId, po)
      case PhaseCompensatingLocks => decodeCompensatingLocks(rbId, po)
      case PhaseCompleted => decodeCompleted(rbId, po)
      case PhaseAborted => decodeAborted(rbId, po)
      case other => failProto(s"Unknown custody rebatch phase code: $other")
    }
  }

  private def decodeUninitialized(rbId: ReBatchId, po: CustodyReBatchStatePO): Uninitialized = {
    val dirty = Vector(
      po.verificationStatus != VerClear,
      po.planInfo.isDefined,
      po.lineageReceiptId.isDefined,
      po.lockFailureReason.isDefined,
      po.faultDetail.isDefined,
      po.terminalRecord.isDefined,
      po.targetItemsTotal != 0L,
      po.targetAmountMinorTotal != 0L,
      po.updatedAtMillis != 0L
    )
    if (dirty.exists(identity)) failProto("uninitialized custody rebatch snapshot cannot carry state fields")
    Uninitialized(rbId)
  }

  private def decodeLockingSources(rbId: ReBatchId, po: CustodyReBatchStatePO): LockingSources = {
    requireEqualInt(po.verificationStatus, VerClear, "LockingSources requires Clear verification_status")
    requireAbsent(po.lineageReceiptId, "lineage_receipt_id")
    requireAbsent(po.lockFailureReason, "lock_failure_reason")
    requireAbsent(po.faultDetail, "fault_detail")
    requireAbsent(po.terminalRecord, "terminal_record")
    requireZeroTargets(po)
    val info = decodePlanInfoFor(rbId, po.planInfo)
    LockingSources(info, po.updatedAtMillis)
  }

  private def decodeCommittingLineage(rbId: ReBatchId, po: CustodyReBatchStatePO): CommittingLineage = {
    requireAbsent(po.lineageReceiptId, "lineage_receipt_id")
    requireAbsent(po.lockFailureReason, "lock_failure_reason")
    requireAbsent(po.terminalRecord, "terminal_record")
    requireZeroTargets(po)
    val info = decodePlanInfoFor(rbId, po.planInfo)
    val ver = decodeVerification(po.verificationStatus, po.faultDetail)
    CommittingLineage(info, ver, po.updatedAtMillis)
  }

  private def decodeMaterializingTargets(rbId: ReBatchId, po: CustodyReBatchStatePO): MaterializingTargets = {
    requireAbsent(po.lockFailureReason, "lock_failure_reason")
    requireAbsent(po.terminalRecord, "terminal_record")
    requireZeroTargets(po)
    val info = decodePlanInfoFor(rbId, po.planInfo)
    val receipt = requireNonBlank(requireOpt(po.lineageReceiptId, "lineage_receipt_id"), "lineage_receipt_id")
    val ver = decodeVerification(po.verificationStatus, po.faultDetail)
    MaterializingTargets(info, receipt, ver, po.updatedAtMillis)
  }

  private def decodeCompensatingLocks(rbId: ReBatchId, po: CustodyReBatchStatePO): CompensatingLocks = {
    requireAbsent(po.lineageReceiptId, "lineage_receipt_id")
    requireAbsent(po.terminalRecord, "terminal_record")
    requireZeroTargets(po)
    val info = decodePlanInfoFor(rbId, po.planInfo)
    val lockReason = requireNonBlank(requireOpt(po.lockFailureReason, "lock_failure_reason"), "lock_failure_reason")
    val ver = decodeVerification(po.verificationStatus, po.faultDetail)
    CompensatingLocks(info, lockReason, ver, po.updatedAtMillis)
  }

  private def decodeCompleted(rbId: ReBatchId, po: CustodyReBatchStatePO): Completed = {
    requireEqualInt(po.verificationStatus, VerClear, "Completed requires Clear verification_status")
    requireAbsent(po.lockFailureReason, "lock_failure_reason")
    requireAbsent(po.faultDetail, "fault_detail")
    val info = decodePlanInfoFor(rbId, po.planInfo)
    if (po.targetItemsTotal != info.sourceItemsTotal) {
      failProto("Completed target_items_total must equal source_items_total")
    }
    if (po.targetAmountMinorTotal != info.sourceAmountMinorTotal) {
      failProto("Completed target_amount_minor_total must equal source_amount_minor_total")
    }
    val receiptOpt = po.lineageReceiptId.map(r => requireNonBlank(r, "lineage_receipt_id"))
    val rec = terminalRecordFromProto(requireOpt(po.terminalRecord, "terminal_record"))
    validateCompletedRecord(rec, receiptOpt)
    Completed(info, receiptOpt, po.targetItemsTotal, po.targetAmountMinorTotal, rec, po.updatedAtMillis)
  }

  private def validateCompletedRecord(rec: ReBatchTerminalRecord, receiptOpt: Option[String]): Unit = rec match {
    case _: ReBatchTerminalRecord.CompletedByMaterialization =>
      if (receiptOpt.isEmpty) failProto("CompletedByMaterialization requires lineage_receipt_id")
    case r: ReBatchTerminalRecord.ResolvedByVerification =>
      r.resolution match {
        case ReBatchVerificationResolution.ConfirmedCompleted => ()
        case ReBatchVerificationResolution.ConfirmedAborted =>
          failProto("Completed snapshot terminal_record must be CompletedByMaterialization or ConfirmedCompleted")
      }
    case _: ReBatchTerminalRecord.AbortedOnLockFailure | _: ReBatchTerminalRecord.AbortedAfterCompensation =>
      failProto("Completed snapshot terminal_record must be CompletedByMaterialization or ConfirmedCompleted")
  }

  private def decodeAborted(rbId: ReBatchId, po: CustodyReBatchStatePO): Aborted = {
    requireEqualInt(po.verificationStatus, VerClear, "Aborted requires Clear verification_status")
    requireAbsent(po.faultDetail, "fault_detail")
    requireZeroTargets(po)
    val info = decodePlanInfoFor(rbId, po.planInfo)
    val receiptOpt = po.lineageReceiptId.map(r => requireNonBlank(r, "lineage_receipt_id"))
    val lockReasonOpt = po.lockFailureReason.map(r => requireNonBlank(r, "lock_failure_reason"))
    val rec = terminalRecordFromProto(requireOpt(po.terminalRecord, "terminal_record"))
    validateAbortedRecord(rec, receiptOpt, lockReasonOpt)
    Aborted(info, receiptOpt, lockReasonOpt, rec, po.updatedAtMillis)
  }

  private def validateAbortedRecord(
      rec: ReBatchTerminalRecord,
      receiptOpt: Option[String],
      lockReasonOpt: Option[String]
  ): Unit = rec match {
    case _: ReBatchTerminalRecord.AbortedOnLockFailure | _: ReBatchTerminalRecord.AbortedAfterCompensation =>
      requireAbsent(receiptOpt, "lineage_receipt_id")
      requireAbsent(lockReasonOpt, "lock_failure_reason")
    case r: ReBatchTerminalRecord.ResolvedByVerification =>
      r.resolution match {
        case ReBatchVerificationResolution.ConfirmedAborted =>
          if (receiptOpt.isDefined && lockReasonOpt.isDefined) {
            failProto("Aborted snapshot cannot carry both lineage_receipt_id and lock_failure_reason")
          }
        case ReBatchVerificationResolution.ConfirmedCompleted =>
          failProto("Aborted snapshot terminal_record cannot carry ConfirmedCompleted")
      }
    case _: ReBatchTerminalRecord.CompletedByMaterialization =>
      failProto("Aborted snapshot terminal_record cannot carry CompletedByMaterialization")
  }

  def sourceSpecToProto(s: ReBatchSourceSpec): ReBatchSourceSpecPO =
    ReBatchSourceSpecPO(
      poolId = s.poolId.value,
      slotId = s.slotId.value,
      entryId = s.entryId.value,
      processBatchId = s.processBatchId.value,
      workOrderId = s.workOrderId.value,
      lotId = s.lotId.value,
      itemCount = s.itemCount,
      amountMinor = s.amountMinor
    )

  def targetSpecToProto(t: ReBatchTargetSpec): ReBatchTargetSpecPO =
    ReBatchTargetSpecPO(
      targetPoolId = t.targetPoolId.value,
      targetProcessBatchId = t.targetProcessBatchId.value,
      workOrderId = t.workOrderId.value,
      lotId = t.lotId.value,
      itemCount = t.itemCount,
      amountMinor = t.amountMinor
    )

  def decodeValidatedSpecs(
      workOrderId: WorkOrderId,
      lotId: LotId,
      rawSources: Seq[ReBatchSourceSpecPO],
      rawTargets: Seq[ReBatchTargetSpecPO],
      expectedItemsTotal: Long,
      expectedAmountMinorTotal: Long
  ): (Vector[ReBatchSourceSpec], Vector[ReBatchTargetSpec]) = {
    if (rawSources.isEmpty) failProto("custody rebatch sources must be non-empty")
    if (rawTargets.isEmpty) failProto("custody rebatch targets must be non-empty")
    val sources = rawSources.iterator.map(decodeSourceSpec).toVector
    val targets = rawTargets.iterator.map(decodeTargetSpec).toVector
    validateSpecsConsistency(workOrderId, lotId, sources, targets, expectedItemsTotal, expectedAmountMinorTotal)
    (sources, targets)
  }

  private def decodeSourceSpec(p: ReBatchSourceSpecPO): ReBatchSourceSpec =
    ReBatchSourceSpec(
      poolId = CustodyPoolId(requireNonBlank(p.poolId, "source.pool_id")),
      slotId = CustodySlotId(requireNonBlank(p.slotId, "source.slot_id")),
      entryId = CustodyEntryId(requireNonBlank(p.entryId, "source.entry_id")),
      processBatchId = ProcessBatchId(requireNonBlank(p.processBatchId, "source.process_batch_id")),
      workOrderId = WorkOrderId(requireNonBlank(p.workOrderId, "source.work_order_id")),
      lotId = LotId(requireNonBlank(p.lotId, "source.lot_id")),
      itemCount = p.itemCount,
      amountMinor = p.amountMinor
    )

  private def decodeTargetSpec(p: ReBatchTargetSpecPO): ReBatchTargetSpec =
    ReBatchTargetSpec(
      targetPoolId = CustodyPoolId(requireNonBlank(p.targetPoolId, "target.target_pool_id")),
      targetProcessBatchId = ProcessBatchId(requireNonBlank(p.targetProcessBatchId, "target.target_process_batch_id")),
      workOrderId = WorkOrderId(requireNonBlank(p.workOrderId, "target.work_order_id")),
      lotId = LotId(requireNonBlank(p.lotId, "target.lot_id")),
      itemCount = p.itemCount,
      amountMinor = p.amountMinor
    )

  private def validateSpecsConsistency(
      workOrderId: WorkOrderId,
      lotId: LotId,
      sources: Vector[ReBatchSourceSpec],
      targets: Vector[ReBatchTargetSpec],
      expectedItemsTotal: Long,
      expectedAmountMinorTotal: Long
  ): Unit = {
    if (!sources.forall(_.workOrderId == workOrderId) || !targets.forall(_.workOrderId == workOrderId)) {
      failProto("custody rebatch sources/targets work_order_id mismatch")
    }
    if (!sources.forall(_.lotId == lotId) || !targets.forall(_.lotId == lotId)) {
      failProto("custody rebatch sources/targets lot_id mismatch")
    }
    if (!CustodyReBatchCommandLogic.areMemberIdentitiesValid(sources, targets)) {
      failProto("custody rebatch sources/targets contain duplicate or overlapping IDs")
    }
    val srcItems = sumPositiveItems(sources.map(_.itemCount), "sources.item_count")
    val tgtItems = sumPositiveItems(targets.map(_.itemCount), "targets.item_count")
    if (srcItems != expectedItemsTotal || tgtItems != expectedItemsTotal) {
      failProto("custody rebatch item conservation mismatch in protobuf payload")
    }
    val srcAmt = sumNonNegativeAmounts(sources.map(_.amountMinor), "sources.amount_minor")
    val tgtAmt = sumNonNegativeAmounts(targets.map(_.amountMinor), "targets.amount_minor")
    if (srcAmt != expectedAmountMinorTotal || tgtAmt != expectedAmountMinorTotal) {
      failProto("custody rebatch amount conservation mismatch in protobuf payload")
    }
  }

  private def sumPositiveItems(values: Vector[Long], field: String): Long =
    CustodyReBatchCommandLogic
      .safeSumBounded(
        values,
        1L,
        CustodyReBatchRejectCodes.EmptyProcessBatch,
        CustodyReBatchRejectCodes.ItemConservationMismatch
      )
      .fold(err => failProto(s"invalid $field: ${err.businessCode}"), identity)

  private def sumNonNegativeAmounts(values: Vector[Long], field: String): Long =
    CustodyReBatchCommandLogic
      .safeSumBounded(
        values,
        0L,
        CustodyReBatchRejectCodes.NegativeAmount,
        CustodyReBatchRejectCodes.AmountConservationMismatch
      )
      .fold(err => failProto(s"invalid $field: ${err.businessCode}"), identity)

  private def planInfoToProto(info: ReBatchPlanInfo): ReBatchPlanInfoPO =
    ReBatchPlanInfoPO(
      rebatchId = info.reBatchId.value,
      workOrderId = info.workOrderId.value,
      lotId = info.lotId.value,
      sources = info.sources.map(sourceSpecToProto),
      targets = info.targets.map(targetSpecToProto),
      sourceItemsTotal = info.sourceItemsTotal,
      sourceAmountMinorTotal = info.sourceAmountMinorTotal,
      initiatedAtMillis = info.initiatedAtMillis
    )

  private def decodePlanInfoFor(expectedId: ReBatchId, opt: Option[ReBatchPlanInfoPO]): ReBatchPlanInfo = {
    val p = requireOpt(opt, "plan_info")
    val infoId = ReBatchId(requireNonBlank(p.rebatchId, "plan_info.rebatch_id"))
    if (infoId != expectedId) failProto("plan_info.rebatch_id mismatch with snapshot rebatch_id")
    val woId = WorkOrderId(requireNonBlank(p.workOrderId, "plan_info.work_order_id"))
    val lotId = LotId(requireNonBlank(p.lotId, "plan_info.lot_id"))
    val (sources, targets) = decodeValidatedSpecs(
      woId,
      lotId,
      p.sources,
      p.targets,
      p.sourceItemsTotal,
      p.sourceAmountMinorTotal
    )
    ReBatchPlanInfo(
      reBatchId = infoId,
      workOrderId = woId,
      lotId = lotId,
      sources = sources,
      targets = targets,
      sourceItemsTotal = p.sourceItemsTotal,
      sourceAmountMinorTotal = p.sourceAmountMinorTotal,
      initiatedAtMillis = p.initiatedAtMillis
    )
  }

  private def verificationToCode(v: ReBatchVerificationState): Int = v match {
    case ReBatchVerificationState.Clear => VerClear
    case _: ReBatchVerificationState.VerificationRequired => VerRequired
  }

  private def decodeVerification(code: Int, detailOpt: Option[ReBatchFaultDetailPO]): ReBatchVerificationState =
    (code, detailOpt) match {
      case (VerClear, None) =>
        ReBatchVerificationState.Clear
      case (VerRequired, Some(d)) =>
        ReBatchVerificationState.VerificationRequired(
          ReBatchFaultDetail(requireNonBlank(d.reason, "fault_detail.reason"), d.recordedAtMillis)
        )
      case _ =>
        failProto("inconsistent verification_status and fault_detail in custody rebatch snapshot")
    }

  private def faultToProto(f: ReBatchFaultDetail): ReBatchFaultDetailPO =
    ReBatchFaultDetailPO(f.reason, f.recordedAtMillis)

  private def terminalRecordToProto(rec: ReBatchTerminalRecord): ReBatchTerminalRecordPO = rec match {
    case ReBatchTerminalRecord.CompletedByMaterialization(atMs) =>
      ReBatchTerminalRecordPO(
        kind = TermCompletedByMaterialization,
        reason = "",
        completedAtMillis = atMs
      )
    case ReBatchTerminalRecord.AbortedOnLockFailure(reason, atMs) =>
      ReBatchTerminalRecordPO(
        kind = TermAbortedOnLockFailure,
        reason = reason,
        completedAtMillis = atMs
      )
    case ReBatchTerminalRecord.AbortedAfterCompensation(lockReason, atMs) =>
      ReBatchTerminalRecordPO(
        kind = TermAbortedAfterCompensation,
        reason = lockReason,
        completedAtMillis = atMs
      )
    case ReBatchTerminalRecord.ResolvedByVerification(opId, reason, res, atMs) =>
      ReBatchTerminalRecordPO(
        kind = TermResolvedByVerification,
        reason = reason,
        operatorId = Some(opId),
        verificationResolution = Some(resolutionToCode(res)),
        completedAtMillis = atMs
      )
  }

  private def terminalRecordFromProto(p: ReBatchTerminalRecordPO): ReBatchTerminalRecord = p.kind match {
    case TermCompletedByMaterialization =>
      if (p.reason.nonEmpty) failProto("unexpected terminal_record.reason on CompletedByMaterialization")
      requireAbsent(p.operatorId, "terminal_record.operator_id")
      requireAbsent(p.verificationResolution, "terminal_record.verification_resolution")
      ReBatchTerminalRecord.CompletedByMaterialization(p.completedAtMillis)
    case TermAbortedOnLockFailure =>
      requireAbsent(p.operatorId, "terminal_record.operator_id")
      requireAbsent(p.verificationResolution, "terminal_record.verification_resolution")
      ReBatchTerminalRecord.AbortedOnLockFailure(
        requireNonBlank(p.reason, "terminal_record.reason"),
        p.completedAtMillis
      )
    case TermAbortedAfterCompensation =>
      requireAbsent(p.operatorId, "terminal_record.operator_id")
      requireAbsent(p.verificationResolution, "terminal_record.verification_resolution")
      ReBatchTerminalRecord.AbortedAfterCompensation(
        requireNonBlank(p.reason, "terminal_record.reason"),
        p.completedAtMillis
      )
    case TermResolvedByVerification =>
      val opId = requireNonBlank(requireOpt(p.operatorId, "terminal_record.operator_id"), "terminal_record.operator_id")
      val reason = requireNonBlank(p.reason, "terminal_record.reason")
      val res = resolutionFromCode(requireOpt(p.verificationResolution, "terminal_record.verification_resolution"))
      ReBatchTerminalRecord.ResolvedByVerification(opId, reason, res, p.completedAtMillis)
    case other =>
      failProto(s"Unknown terminal_record.kind code: $other")
  }

  def resolutionToCode(res: ReBatchVerificationResolution): Int = res match {
    case ReBatchVerificationResolution.ConfirmedCompleted => ResConfirmedCompleted
    case ReBatchVerificationResolution.ConfirmedAborted => ResConfirmedAborted
  }

  def resolutionFromCode(code: Int): ReBatchVerificationResolution = code match {
    case ResConfirmedCompleted => ReBatchVerificationResolution.ConfirmedCompleted
    case ResConfirmedAborted => ReBatchVerificationResolution.ConfirmedAborted
    case other => failProto(s"Unknown ReBatchVerificationResolution code: $other")
  }

  def requireSchema(version: Int): Unit =
    if (version != CurrentSchemaVersion) failProto(s"Unsupported custody rebatch schema version: $version")

  def requireOpt[A](opt: Option[A], field: String): A =
    opt.getOrElse(failProto(s"Missing required custody rebatch protobuf field: $field"))

  def requireNonBlank(value: String, field: String): String = {
    if (value.trim.isEmpty) failProto(s"blank $field in custody rebatch payload")
    value
  }

  private def requireAbsent[A](opt: Option[A], field: String): Unit =
    if (opt.isDefined) failProto(s"unexpected field $field present in custody rebatch snapshot")

  private def requireEqualInt(actual: Int, expected: Int, msg: String): Unit =
    if (actual != expected) failProto(s"$msg (actual=$actual expected=$expected)")

  private def requireZeroTargets(po: CustodyReBatchStatePO): Unit = {
    if (po.targetItemsTotal != 0L)
      failProto(s"non-Completed target_items_total must be 0 (actual=${po.targetItemsTotal})")
    if (po.targetAmountMinorTotal != 0L) {
      failProto(s"non-Completed target_amount_minor_total must be 0 (actual=${po.targetAmountMinorTotal})")
    }
  }

  // scalafix:off DisableSyntax.throw
  def failProto(message: String): Nothing =
    throw new IllegalArgumentException(message)
  // scalafix:on DisableSyntax.throw
}

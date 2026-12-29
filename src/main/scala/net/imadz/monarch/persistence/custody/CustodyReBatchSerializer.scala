package net.imadz.monarch.persistence.custody

import akka.serialization.SerializerWithStringManifest
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.proto._

/** Pure Protobuf serializer for `CustodyReBatchEvent` and `CustodyReBatchState` (`R-22`, zero Java/Jackson
  * serialization). Rejects unknown manifests, unknown schema versions, empty oneofs, unknown enum codes, blank IDs,
  * same-WorkOrder/lotId violations, and dual-dimension conservation mismatches fail-closed.
  */
final class CustodyReBatchSerializer extends SerializerWithStringManifest {
  import CustodyReBatchSerializer._
  import CustodyReBatchStateSerializer.failProto

  override def identifier: Int = Identifier

  override def manifest(o: AnyRef): String = o match {
    case _: CustodyReBatchEvent => EventManifest
    case _: CustodyReBatchState => StateManifest
    case other => failProto(s"Unsupported custody rebatch type: ${other.getClass.getName}")
  }

  override def toBinary(o: AnyRef): Array[Byte] = o match {
    case ev: CustodyReBatchEvent => eventToProto(ev).toByteArray
    case st: CustodyReBatchState => stateToProto(st).toByteArray
    case other => failProto(s"Unsupported custody rebatch type: ${other.getClass.getName}")
  }

  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = manifest match {
    case EventManifest => eventFromProto(CustodyReBatchEventPO.parseFrom(bytes))
    case StateManifest => stateFromProto(CustodyReBatchStatePO.parseFrom(bytes))
    case other => failProto(s"Unknown custody rebatch manifest: $other")
  }
}

object CustodyReBatchSerializer {
  import CustodyReBatchStateSerializer._

  val Identifier: Int = 77102186
  val ManifestPrefix: String = "rebatch.v1."
  val EventManifest: String = s"${ManifestPrefix}event"
  val StateManifest: String = s"${ManifestPrefix}state"
  val CurrentSchemaVersion: Int = CustodyReBatchStateSerializer.CurrentSchemaVersion

  def stateToProto(state: CustodyReBatchState): CustodyReBatchStatePO =
    CustodyReBatchStateSerializer.stateToProto(state)

  def stateFromProto(po: CustodyReBatchStatePO): CustodyReBatchState =
    CustodyReBatchStateSerializer.stateFromProto(po)

  def eventToProto(event: CustodyReBatchEvent): CustodyReBatchEventPO = {
    val arm = event match {
      case e: CustodyReBatchProgressionEvent => progressionToProto(e)
      case e: CustodyReBatchRecoveryEvent => recoveryToProto(e)
    }
    CustodyReBatchEventPO(schemaVersion = CurrentSchemaVersion, event = arm)
  }

  private def progressionToProto(event: CustodyReBatchProgressionEvent): CustodyReBatchEventPO.Event = {
    import CustodyReBatchEvent._
    import CustodyReBatchEventPO.Event
    event match {
      case e: ReBatchInitiated =>
        Event.RebatchInitiated(
          ReBatchInitiatedPO(
            rebatchId = e.reBatchId.value,
            workOrderId = e.workOrderId.value,
            lotId = e.lotId.value,
            sources = e.sources.map(sourceSpecToProto),
            targets = e.targets.map(targetSpecToProto),
            sourceItemsTotal = e.sourceItemsTotal,
            sourceAmountMinorTotal = e.sourceAmountMinorTotal,
            atMillis = e.atMillis
          )
        )
      case e: ReBatchSourcesLocked =>
        Event.RebatchSourcesLocked(
          ReBatchSourcesLockedPO(e.reBatchId.value, e.lockedItemsTotal, e.lockedAmountMinorTotal, e.atMillis)
        )
      case e: ReBatchLineageCommitted =>
        Event.RebatchLineageCommitted(
          ReBatchLineageCommittedPO(e.reBatchId.value, e.lineageReceiptId, e.atMillis)
        )
      case e: ReBatchTargetsMaterialized =>
        Event.RebatchTargetsMaterialized(
          ReBatchTargetsMaterializedPO(
            e.reBatchId.value,
            e.materializedItemsTotal,
            e.materializedAmountMinorTotal,
            e.atMillis
          )
        )
    }
  }

  private def recoveryToProto(event: CustodyReBatchRecoveryEvent): CustodyReBatchEventPO.Event = {
    import CustodyReBatchEvent._
    import CustodyReBatchEventPO.Event
    event match {
      case e: ReBatchSourceLockFailed =>
        Event.RebatchSourceLockFailed(
          ReBatchSourceLockFailedPO(e.reBatchId.value, e.hasPartialLocks, e.reason, e.atMillis)
        )
      case e: ReBatchLocksCompensated =>
        Event.RebatchLocksCompensated(ReBatchLocksCompensatedPO(e.reBatchId.value, e.atMillis))
      case e: ReBatchFaultRecorded =>
        Event.RebatchFaultRecorded(ReBatchFaultRecordedPO(e.reBatchId.value, e.reason, e.atMillis))
      case e: ReBatchVerificationResolved =>
        Event.RebatchVerificationResolved(
          ReBatchVerificationResolvedPO(
            rebatchId = e.reBatchId.value,
            operatorId = e.operatorId,
            reason = e.reason,
            resolution = resolutionToCode(e.resolution),
            verifiedTargetItemsTotal = e.verifiedTargetItemsTotal,
            verifiedTargetAmountMinorTotal = e.verifiedTargetAmountMinorTotal,
            atMillis = e.atMillis
          )
        )
    }
  }

  def eventFromProto(po: CustodyReBatchEventPO): CustodyReBatchEvent = {
    import CustodyReBatchEvent._
    import CustodyReBatchEventPO.Event
    requireSchema(po.schemaVersion)
    po.event match {
      case Event.RebatchInitiated(p) => decodeInitiatedEvent(p)
      case Event.RebatchSourcesLocked(p) =>
        requirePositiveItems(p.lockedItemsTotal, "ReBatchSourcesLocked.locked_items_total")
        requireNonNegativeAmount(p.lockedAmountMinorTotal, "ReBatchSourcesLocked.locked_amount_minor_total")
        ReBatchSourcesLocked(
          ReBatchId(requireNonBlank(p.rebatchId, "rebatch_id")),
          p.lockedItemsTotal,
          p.lockedAmountMinorTotal,
          p.atMillis
        )
      case Event.RebatchSourceLockFailed(p) =>
        ReBatchSourceLockFailed(
          ReBatchId(requireNonBlank(p.rebatchId, "rebatch_id")),
          p.hasPartialLocks,
          requireNonBlank(p.reason, "reason"),
          p.atMillis
        )
      case Event.RebatchLineageCommitted(p) =>
        ReBatchLineageCommitted(
          ReBatchId(requireNonBlank(p.rebatchId, "rebatch_id")),
          requireNonBlank(p.lineageReceiptId, "lineage_receipt_id"),
          p.atMillis
        )
      case other => decodeTailEvent(other)
    }
  }

  private def decodeInitiatedEvent(p: ReBatchInitiatedPO): CustodyReBatchEvent.ReBatchInitiated = {
    val rbId = ReBatchId(requireNonBlank(p.rebatchId, "rebatch_id"))
    val woId = WorkOrderId(requireNonBlank(p.workOrderId, "work_order_id"))
    val lotId = LotId(requireNonBlank(p.lotId, "lot_id"))
    val (sources, targets) = decodeValidatedSpecs(
      woId,
      lotId,
      p.sources,
      p.targets,
      p.sourceItemsTotal,
      p.sourceAmountMinorTotal
    )
    CustodyReBatchEvent.ReBatchInitiated(
      reBatchId = rbId,
      workOrderId = woId,
      lotId = lotId,
      sources = sources,
      targets = targets,
      sourceItemsTotal = p.sourceItemsTotal,
      sourceAmountMinorTotal = p.sourceAmountMinorTotal,
      atMillis = p.atMillis
    )
  }

  private def decodeTailEvent(ev: CustodyReBatchEventPO.Event): CustodyReBatchEvent = {
    import CustodyReBatchEvent._
    import CustodyReBatchEventPO.Event
    ev match {
      case Event.RebatchTargetsMaterialized(p) =>
        requirePositiveItems(p.materializedItemsTotal, "ReBatchTargetsMaterialized.materialized_items_total")
        requireNonNegativeAmount(
          p.materializedAmountMinorTotal,
          "ReBatchTargetsMaterialized.materialized_amount_minor_total"
        )
        ReBatchTargetsMaterialized(
          ReBatchId(requireNonBlank(p.rebatchId, "rebatch_id")),
          p.materializedItemsTotal,
          p.materializedAmountMinorTotal,
          p.atMillis
        )
      case Event.RebatchLocksCompensated(p) =>
        ReBatchLocksCompensated(ReBatchId(requireNonBlank(p.rebatchId, "rebatch_id")), p.atMillis)
      case Event.RebatchFaultRecorded(p) =>
        ReBatchFaultRecorded(
          ReBatchId(requireNonBlank(p.rebatchId, "rebatch_id")),
          requireNonBlank(p.reason, "reason"),
          p.atMillis
        )
      case Event.RebatchVerificationResolved(p) =>
        decodeVerificationResolvedEvent(p)
      case _ =>
        failProto("custody rebatch event with empty oneof")
    }
  }

  private def decodeVerificationResolvedEvent(
      p: ReBatchVerificationResolvedPO
  ): CustodyReBatchEvent.ReBatchVerificationResolved = {
    val res = resolutionFromCode(p.resolution)
    res match {
      case ReBatchVerificationResolution.ConfirmedCompleted =>
        requirePositiveItems(p.verifiedTargetItemsTotal, "ReBatchVerificationResolved.verified_target_items_total")
        requireNonNegativeAmount(
          p.verifiedTargetAmountMinorTotal,
          "ReBatchVerificationResolved.verified_target_amount_minor_total"
        )
      case ReBatchVerificationResolution.ConfirmedAborted =>
        if (p.verifiedTargetItemsTotal != 0L || p.verifiedTargetAmountMinorTotal != 0L) {
          failProto("ConfirmedAborted ReBatchVerificationResolved must carry zero verified target totals")
        }
    }
    CustodyReBatchEvent.ReBatchVerificationResolved(
      reBatchId = ReBatchId(requireNonBlank(p.rebatchId, "rebatch_id")),
      operatorId = requireNonBlank(p.operatorId, "operator_id"),
      reason = requireNonBlank(p.reason, "reason"),
      resolution = res,
      verifiedTargetItemsTotal = p.verifiedTargetItemsTotal,
      verifiedTargetAmountMinorTotal = p.verifiedTargetAmountMinorTotal,
      atMillis = p.atMillis
    )
  }

  private def requirePositiveItems(value: Long, field: String): Unit =
    if (value < 1L) failProto(s"$field must be >= 1")

  private def requireNonNegativeAmount(value: Long, field: String): Unit =
    if (value < 0L) failProto(s"$field must be >= 0")
}

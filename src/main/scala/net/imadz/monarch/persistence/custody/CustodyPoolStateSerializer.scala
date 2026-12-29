package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.proto._

/** Pure Protobuf state & shared-record codec helpers for `CustodyPoolSerializer` (`R-22`, fail-closed on unknown schema
  * versions, enum codes, duplicate keys, incomplete locks, and non-empty vacant snapshots).
  */
private[custody] object CustodyPoolStateSerializer {

  val CurrentSchemaVersion: Int = 1

  private val PhaseUninitialized: Int = 1
  private val PhaseActive: Int = 2
  private val PhaseDraining: Int = 3
  private val PhaseClosed: Int = 4

  private val ZoneAreaOutput: Int = 1
  private val ZoneAreaStaging: Int = 2
  private val ZoneSharedStaging: Int = 3

  private val DwellNone: Int = 1
  private val DwellWarning: Int = 2
  private val DwellEscalated: Int = 3

  def stateToProto(state: CustodyPoolState): CustodyPoolStatePO = state match {
    case CustodyPoolState.Uninitialized(poolId) =>
      CustodyPoolStatePO(schemaVersion = CurrentSchemaVersion, poolId = poolId.value, poolPhase = PhaseUninitialized)
    case op: CustodyPoolState.Operational =>
      val phaseCode = op match {
        case _: CustodyPoolState.Active => PhaseActive
        case _: CustodyPoolState.Draining => PhaseDraining
      }
      CustodyPoolStatePO(
        schemaVersion = CurrentSchemaVersion,
        poolId = op.config.poolId.value,
        poolPhase = phaseCode,
        zoneKind = zoneKindToCode(op.config.zoneKind),
        boundAreaId = op.config.boundAreaId.map(_.value),
        maxBatchSlots = op.config.maxBatchSlots,
        maxTotalItems = op.config.maxTotalItems,
        partitionCaps = encodePartitionCaps(op.config.partitionCaps),
        reservedSlots = op.ledger.reservedBySlot.values.toVector.sortBy(_.slotId.value).map(reservedToProto),
        materialEntries = op.ledger.entriesBySlot.values.toVector.sortBy(_.slotId.value).map(materialToProto),
        audit = Some(auditToProto(op.audit))
      )
    case CustodyPoolState.Closed(cfg, audit) =>
      CustodyPoolStatePO(
        schemaVersion = CurrentSchemaVersion,
        poolId = cfg.poolId.value,
        poolPhase = PhaseClosed,
        zoneKind = zoneKindToCode(cfg.zoneKind),
        boundAreaId = cfg.boundAreaId.map(_.value),
        maxBatchSlots = cfg.maxBatchSlots,
        maxTotalItems = cfg.maxTotalItems,
        partitionCaps = encodePartitionCaps(cfg.partitionCaps),
        audit = Some(auditToProto(audit))
      )
  }

  def stateFromProto(po: CustodyPoolStatePO): CustodyPoolState = {
    requireSchema(po.schemaVersion)
    po.poolPhase match {
      case PhaseUninitialized =>
        requireUninitializedEmpty(po)
        CustodyPoolState.Uninitialized(CustodyPoolId(requireNonBlank(po.poolId, "pool_id")))
      case PhaseActive =>
        val cfg = decodeConfig(po)
        CustodyPoolState.Active(cfg, decodeLedger(cfg, po), auditFromProto(requireOpt(po.audit, "audit")))
      case PhaseDraining =>
        val cfg = decodeConfig(po)
        CustodyPoolState.Draining(cfg, decodeLedger(cfg, po), auditFromProto(requireOpt(po.audit, "audit")))
      case PhaseClosed =>
        if (po.reservedSlots.nonEmpty || po.materialEntries.nonEmpty) {
          failProto("closed custody pool snapshot cannot carry non-empty slots")
        }
        CustodyPoolState.Closed(decodeConfig(po), auditFromProto(requireOpt(po.audit, "audit")))
      case other =>
        failProto(s"Unknown custody pool phase code: $other")
    }
  }

  def encodePartitionCaps(caps: Map[CustodyPartitionId, CustodyPartitionCap]): Vector[CustodyPartitionCapPO] =
    caps.toVector.sortBy(_._1.value).map { case (pId, cap) =>
      CustodyPartitionCapPO(pId.value, cap.maxBatchSlots, cap.maxTotalItems)
    }

  def decodeUniquePartitionCaps(
      raw: Seq[CustodyPartitionCapPO]
  ): Map[CustodyPartitionId, CustodyPartitionCap] = {
    val pairs = raw.map(p => CustodyPartitionId(p.partitionId) -> CustodyPartitionCap(p.maxBatchSlots, p.maxTotalItems))
    val asMap = pairs.toMap
    if (asMap.size != pairs.size) failProto("duplicate partition_id in custody pool payload")
    asMap
  }

  def reservedToProto(r: ReservedSlot): CustodyReservedSlotPO =
    CustodyReservedSlotPO(
      slotId = r.slotId.value,
      reservationId = r.reservationId.value,
      partitionId = r.partitionId.value,
      processBatchId = r.processBatchId.value,
      workOrderId = r.workOrderId.value,
      lotId = r.lotId.value,
      originalLotId = r.originalLotId.value,
      itemCount = r.itemCount,
      amountMinor = r.amountMinor,
      reservedAtMillis = r.reservedAtMillis,
      leaseExpiresAtMillis = r.leaseExpiresAtMillis
    )

  def reservedFromProto(p: CustodyReservedSlotPO): ReservedSlot = {
    if (p.leaseExpiresAtMillis <= p.reservedAtMillis) {
      failProto("invalid reservation lease span in custody pool payload")
    }
    ReservedSlot(
      slotId = CustodySlotId(requireNonBlank(p.slotId, "slot_id")),
      reservationId = CustodyReservationId(requireNonBlank(p.reservationId, "reservation_id")),
      partitionId = CustodyPartitionId(requireNonBlank(p.partitionId, "partition_id")),
      processBatchId = ProcessBatchId(requireNonBlank(p.processBatchId, "process_batch_id")),
      workOrderId = WorkOrderId(requireNonBlank(p.workOrderId, "work_order_id")),
      lotId = LotId(requireNonBlank(p.lotId, "lot_id")),
      originalLotId = OriginalLotId(requireNonBlank(p.originalLotId, "original_lot_id")),
      itemCount = p.itemCount,
      amountMinor = p.amountMinor,
      reservedAtMillis = p.reservedAtMillis,
      leaseExpiresAtMillis = p.leaseExpiresAtMillis
    )
  }

  def zoneKindToCode(kind: CustodyZoneKind): Int = kind match {
    case CustodyZoneKind.AreaOutput => ZoneAreaOutput
    case CustodyZoneKind.AreaStaging => ZoneAreaStaging
    case CustodyZoneKind.SharedStaging => ZoneSharedStaging
  }

  def zoneKindFromCode(code: Int): CustodyZoneKind = code match {
    case ZoneAreaOutput => CustodyZoneKind.AreaOutput
    case ZoneAreaStaging => CustodyZoneKind.AreaStaging
    case ZoneSharedStaging => CustodyZoneKind.SharedStaging
    case other => failProto(s"Unknown custody zone_kind code: $other")
  }

  def escalatedDwellToCode(level: DwellAlertLevel): Int = level match {
    case DwellAlertLevel.Warning => DwellWarning
    case DwellAlertLevel.Escalated => DwellEscalated
    case DwellAlertLevel.None => failProto("CustodyDwellAlertEscalated cannot encode DwellAlertLevel.None")
  }

  def escalatedDwellFromCode(code: Int): DwellAlertLevel = code match {
    case DwellWarning => DwellAlertLevel.Warning
    case DwellEscalated => DwellAlertLevel.Escalated
    case other => failProto(s"Invalid escalated dwell_alert_level code: $other")
  }

  def requireSchema(version: Int): Unit =
    if (version != CurrentSchemaVersion) failProto(s"Unsupported custody pool schema version: $version")

  def requireOpt[A](opt: Option[A], field: String): A =
    opt.getOrElse(failProto(s"Missing required custody pool protobuf field: $field"))

  private def requireNonBlank(value: String, field: String): String = {
    if (value.trim.isEmpty) failProto(s"blank $field in custody pool payload")
    value
  }

  // scalafix:off DisableSyntax.throw
  def failProto(message: String): Nothing =
    throw new IllegalArgumentException(message)
  // scalafix:on DisableSyntax.throw

  private def requireUninitializedEmpty(po: CustodyPoolStatePO): Unit = {
    val nonEmpty = Vector(
      po.reservedSlots.nonEmpty,
      po.materialEntries.nonEmpty,
      po.partitionCaps.nonEmpty,
      po.audit.isDefined,
      po.zoneKind != 0,
      po.boundAreaId.isDefined,
      po.maxBatchSlots != 0L,
      po.maxTotalItems != 0L
    )
    if (nonEmpty.exists(identity)) {
      failProto("uninitialized custody pool snapshot cannot carry config, slots, or audit")
    }
  }

  private def decodeConfig(po: CustodyPoolStatePO): CustodyPoolConfig = {
    val cfg = CustodyPoolConfig(
      poolId = CustodyPoolId(po.poolId),
      zoneKind = zoneKindFromCode(po.zoneKind),
      boundAreaId = po.boundAreaId.map(AreaId.apply),
      maxBatchSlots = po.maxBatchSlots,
      maxTotalItems = po.maxTotalItems,
      partitionCaps = decodeUniquePartitionCaps(po.partitionCaps)
    )
    validateDecodedConfig(cfg)
  }

  private def validateDecodedConfig(cfg: CustodyPoolConfig): CustodyPoolConfig = {
    if (cfg.poolId.value.trim.isEmpty) failProto("blank pool_id in custody pool snapshot")
    validateZoneAreaBinding(cfg.zoneKind, cfg.boundAreaId)
    if (cfg.maxBatchSlots < 1L || cfg.maxTotalItems < cfg.maxBatchSlots || cfg.partitionCaps.isEmpty) {
      failProto("invalid global capacity config in custody pool snapshot")
    }
    cfg.partitionCaps.foreach { case (pId, cap) => validatePartitionCap(cfg, pId, cap) }
    cfg
  }

  private def validateZoneAreaBinding(zoneKind: CustodyZoneKind, boundAreaId: Option[AreaId]): Unit = {
    val areaPresent = boundAreaId match {
      case Some(a) => a.value.trim.nonEmpty
      case None => false
    }
    val areaValid = if (zoneKind.requiresBoundArea) areaPresent else boundAreaId.isEmpty
    if (!areaValid) failProto("zone_kind and bound_area_id mismatch in custody pool snapshot")
  }

  private def validatePartitionCap(
      cfg: CustodyPoolConfig,
      pId: CustodyPartitionId,
      cap: CustodyPartitionCap
  ): Unit = {
    if (pId.value.trim.isEmpty || cap.maxBatchSlots < 1L || cap.maxTotalItems < cap.maxBatchSlots) {
      failProto(s"invalid partition cap for ${pId.value} in custody pool snapshot")
    }
    if (cap.maxBatchSlots > cfg.maxBatchSlots || cap.maxTotalItems > cfg.maxTotalItems) {
      failProto(s"partition cap exceeds global cap for ${pId.value} in custody pool snapshot")
    }
  }

  private def decodeLedger(cfg: CustodyPoolConfig, po: CustodyPoolStatePO): CustodyPoolLedger = {
    val reserved = po.reservedSlots.map(reservedFromProto)
    val resMap = reserved.map(r => r.slotId -> r).toMap
    if (resMap.size != reserved.size) failProto("duplicate reserved slot_id in custody pool snapshot")
    val materials = po.materialEntries.map(materialFromProto)
    val matMap = materials.map(m => m.slotId -> m).toMap
    if (matMap.size != materials.size) failProto("duplicate material slot_id in custody pool snapshot")
    if (resMap.keySet.intersect(matMap.keySet).nonEmpty) {
      failProto("overlapping reserved and material slot_id in custody pool snapshot")
    }
    val ledger = CustodyPoolLedger(resMap, matMap)
    validateDecodedLedger(cfg, reserved, materials, ledger)
  }

  private def validateDecodedLedger(
      cfg: CustodyPoolConfig,
      reserved: Seq[ReservedSlot],
      materials: Seq[MaterialCustodyEntry],
      ledger: CustodyPoolLedger
  ): CustodyPoolLedger = {
    val allResIds = reserved.map(_.reservationId) ++ materials.map(_.baseEntry.reservationId)
    if (allResIds.distinct.size != allResIds.size) failProto("duplicate reservation_id in custody pool snapshot")
    val allEntryIds = materials.map(_.baseEntry.entryId)
    if (allEntryIds.distinct.size != allEntryIds.size) failProto("duplicate entry_id in custody pool snapshot")
    val allBatchIds = reserved.map(_.processBatchId) ++ materials.map(_.processBatchId)
    if (allBatchIds.distinct.size != allBatchIds.size) failProto("duplicate process_batch_id in custody pool snapshot")
    validateSlotBoundsAndCaps(cfg, reserved ++ materials, ledger)
  }

  private def validateSlotBoundsAndCaps(
      cfg: CustodyPoolConfig,
      allSlots: Seq[CustodySlotRecord],
      ledger: CustodyPoolLedger
  ): CustodyPoolLedger = {
    allSlots.foreach { rec =>
      if (!cfg.partitionCaps.contains(rec.partitionId)) {
        failProto(s"unknown partition_id '${rec.partitionId.value}' in custody pool snapshot")
      }
      if (rec.itemCount < 1L || rec.amountMinor < 0L) {
        failProto(s"invalid item_count or amount_minor on slot '${rec.slotId.value}' in custody pool snapshot")
      }
    }
    val totalSlots = ledger.occupiedSlots + ledger.reservedSlots
    val totalItems = checkedSum(allSlots.map(_.itemCount), "items")
    val _ = checkedSum(allSlots.map(_.amountMinor), "amountMinor")
    if (totalSlots > cfg.maxBatchSlots || totalItems > cfg.maxTotalItems) {
      failProto("snapshot occupancy exceeds global capacity limits")
    }
    cfg.partitionCaps.foreach { case (pId, cap) =>
      val pSlots = ledger.partitionOccupiedSlots(pId) + ledger.partitionReservedSlots(pId)
      val pItems = ledger.partitionOccupiedItems(pId) + ledger.partitionReservedItems(pId)
      if (pSlots > cap.maxBatchSlots || pItems > cap.maxTotalItems) {
        failProto(s"snapshot occupancy exceeds partition '${pId.value}' capacity limits")
      }
    }
    ledger
  }

  private def checkedSum(values: Seq[Long], label: String): Long =
    values.foldLeft(0L) { (acc, v) =>
      if (v > Long.MaxValue - acc) failProto(s"snapshot $label sum overflow")
      else acc + v
    }

  private def materialToProto(m: MaterialCustodyEntry): CustodyMaterialEntryPO = {
    val b = m.baseEntry
    val (lockedRbId, lockedAt) = m match {
      case _: OccupiedEntry => (None, None)
      case l: LockedForReBatchEntry => (Some(l.reBatchId.value), Some(l.lockedAtMillis))
    }
    CustodyMaterialEntryPO(
      slotId = b.slotId.value,
      entryId = b.entryId.value,
      reservationId = b.reservationId.value,
      partitionId = b.partitionId.value,
      processBatchId = b.processBatchId.value,
      workOrderId = b.workOrderId.value,
      lotId = b.lotId.value,
      originalLotId = b.originalLotId.value,
      custodyKey = b.custodyKey.value,
      itemCount = b.itemCount,
      amountMinor = b.amountMinor,
      storedAtMillis = b.storedAtMillis,
      dwellAlertLevel = dwellToCode(b.dwellAlertLevel),
      dwellEscalatedAtMillis = b.dwellEscalatedAtMillis,
      lockedRebatchId = lockedRbId,
      lockedAtMillis = lockedAt
    )
  }

  private def materialFromProto(p: CustodyMaterialEntryPO): MaterialCustodyEntry = {
    val dwellLevel = dwellFromCode(p.dwellAlertLevel)
    validateDwellMetadata(dwellLevel, p.dwellEscalatedAtMillis)
    val base = OccupiedEntry(
      slotId = CustodySlotId(requireNonBlank(p.slotId, "slot_id")),
      entryId = CustodyEntryId(requireNonBlank(p.entryId, "entry_id")),
      reservationId = CustodyReservationId(requireNonBlank(p.reservationId, "reservation_id")),
      partitionId = CustodyPartitionId(requireNonBlank(p.partitionId, "partition_id")),
      processBatchId = ProcessBatchId(requireNonBlank(p.processBatchId, "process_batch_id")),
      workOrderId = WorkOrderId(requireNonBlank(p.workOrderId, "work_order_id")),
      lotId = LotId(requireNonBlank(p.lotId, "lot_id")),
      originalLotId = OriginalLotId(requireNonBlank(p.originalLotId, "original_lot_id")),
      custodyKey = CustodyKey(requireNonBlank(p.custodyKey, "custody_key")),
      itemCount = p.itemCount,
      amountMinor = p.amountMinor,
      storedAtMillis = p.storedAtMillis,
      dwellAlertLevel = dwellLevel,
      dwellEscalatedAtMillis = p.dwellEscalatedAtMillis
    )
    (p.lockedRebatchId, p.lockedAtMillis) match {
      case (None, None) => base
      case (Some(rbId), Some(lockedAt)) =>
        LockedForReBatchEntry(base, ReBatchId(requireNonBlank(rbId, "locked_rebatch_id")), lockedAt)
      case _ => failProto("incomplete lock metadata on custody material entry")
    }
  }

  private def validateDwellMetadata(level: DwellAlertLevel, escalatedAtMillis: Option[Long]): Unit =
    (level, escalatedAtMillis) match {
      case (DwellAlertLevel.None, None) => ()
      case (DwellAlertLevel.Warning | DwellAlertLevel.Escalated, Some(_)) => ()
      case _ => failProto("inconsistent dwell_alert_level and dwell_escalated_at_millis in custody material entry")
    }

  private def auditToProto(a: CustodyPoolAudit): CustodyPoolAuditPO =
    CustodyPoolAuditPO(a.operatorId, a.reason, a.updatedAtMillis)

  private def auditFromProto(p: CustodyPoolAuditPO): CustodyPoolAudit =
    CustodyPoolAudit(
      requireNonBlank(p.operatorId, "audit.operator_id"),
      requireNonBlank(p.reason, "audit.reason"),
      p.updatedAtMillis
    )

  private def dwellToCode(level: DwellAlertLevel): Int = level match {
    case DwellAlertLevel.None => DwellNone
    case DwellAlertLevel.Warning => DwellWarning
    case DwellAlertLevel.Escalated => DwellEscalated
  }

  private def dwellFromCode(code: Int): DwellAlertLevel = code match {
    case DwellNone => DwellAlertLevel.None
    case DwellWarning => DwellAlertLevel.Warning
    case DwellEscalated => DwellAlertLevel.Escalated
    case other => failProto(s"Unknown dwell_alert_level code: $other")
  }
}

package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._

/** Immutable L1 transfer header captured atomically on `TransferPlanned`. */
final case class TransferPlanInfo(
    transferId: TransferId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    itemCount: Long,
    amountMinor: Long,
    sourceLocation: CustodyLocationRef,
    conveyanceUnitId: Option[ConveyanceUnitId],
    plannedAtMillis: Long
) {
  def toTransferView(
      custodyStage: String,
      destBinding: String,
      verificationStatus: String,
      driverHookActive: Boolean,
      destLocation: CustodyLocationRef,
      reservationOpt: Option[DestinationReservation],
      custodyKey: Option[CustodyKey],
      attemptEpoch: Long,
      divertCount: Long,
      faultDetail: Option[TransferFaultDetail],
      terminalRecord: Option[TransferTerminalRecord],
      updatedAtMillis: Long
  ): DeliveryTransferView =
    DeliveryTransferView(
      transferId = transferId,
      processBatchId = Some(processBatchId),
      workOrderId = Some(workOrderId),
      lotId = Some(lotId),
      itemCount = itemCount,
      amountMinor = amountMinor,
      custodyStage = custodyStage,
      destBinding = destBinding,
      verificationStatus = verificationStatus,
      driverHookActive = driverHookActive,
      sourceLocation = Some(sourceLocation),
      destLocation = Some(destLocation),
      reservationId = reservationOpt.map(_.reservationId),
      leaseExpiresAtMillis = reservationOpt.map(_.leaseExpiresAtMillis),
      custodyKey = custodyKey,
      attemptEpoch = attemptEpoch,
      divertCount = divertCount,
      conveyanceUnitId = conveyanceUnitId,
      faultDetail = faultDetail,
      terminalRecord = terminalRecord,
      updatedAtMillis = updatedAtMillis
    )
}

/** Bound destination reservation proof held in `Planned`, `Acquiring`, `InTransit(Reserved)`, and `Depositing`. */
final case class DestinationReservation(
    destLocation: CustodyLocationRef,
    reservationId: CustodyReservationId,
    leaseExpiresAtMillis: Long
)

/** Immutable audit detail recorded when a transfer enters sticky `VerificationRequired`. */
final case class TransferFaultDetail(
    reason: String,
    recordedAtMillis: Long
)

/** Region 2 (`DestBinding`) orthogonal sub-state for `InTransit` — the ONLY stage permitted to become `Unbound`. */
sealed trait TransferDestBinding {
  def name: String
  def destLocation: CustodyLocationRef
  def reservationOpt: Option[DestinationReservation]
}

object TransferDestBinding {

  final case class Reserved(reservation: DestinationReservation) extends TransferDestBinding {
    override val name: String = TransferDestBindingNames.Reserved
    override def destLocation: CustodyLocationRef = reservation.destLocation
    override def reservationOpt: Option[DestinationReservation] = Some(reservation)
  }

  final case class Unbound(
      lastDestLocation: CustodyLocationRef,
      lostReason: String,
      unboundAtMillis: Long
  ) extends TransferDestBinding {
    override val name: String = TransferDestBindingNames.Unbound
    override def destLocation: CustodyLocationRef = lastDestLocation
    override def reservationOpt: Option[DestinationReservation] = None
  }
}

/** Region 3 (`Verification`) orthogonal sub-state for active stages (`Acquiring`, `InTransit`, `Depositing`). */
sealed trait TransferVerificationState {
  def statusName: String
  def isClear: Boolean
  def faultDetailOpt: Option[TransferFaultDetail]
}

object TransferVerificationState {

  case object Clear extends TransferVerificationState {
    override val statusName: String = TransferVerificationStatusNames.Clear
    override val isClear: Boolean = true
    override val faultDetailOpt: Option[TransferFaultDetail] = None
  }

  final case class VerificationRequired(detail: TransferFaultDetail) extends TransferVerificationState {
    override val statusName: String = TransferVerificationStatusNames.VerificationRequired
    override val isClear: Boolean = false
    override val faultDetailOpt: Option[TransferFaultDetail] = Some(detail)
  }
}

/** Audited terminal closure provenance recorded on `Delivered` or `AbortedAtSource`. */
sealed trait TransferTerminalRecord {
  def completedAtMillis: Long
}

object TransferTerminalRecord {
  final case class DeliveredByDeposit(
      depositReceiptId: String,
      completedAtMillis: Long
  ) extends TransferTerminalRecord

  final case class AbortedBeforeUnload(
      reason: String,
      completedAtMillis: Long
  ) extends TransferTerminalRecord

  final case class ResolvedByVerification(
      operatorId: String,
      reason: String,
      resolution: TransferVerificationResolution,
      completedAtMillis: Long
  ) extends TransferTerminalRecord
}

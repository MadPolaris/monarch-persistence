package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._

/** Sealed journal event hierarchy for `DeliveryTransfer` (strictly 1:1 with P0 §2 rows 80-91: 12 events). */
sealed trait DeliveryTransferEvent
sealed trait DeliveryTransferLifecycleEvent extends DeliveryTransferEvent
sealed trait DeliveryTransferMovementEvent extends DeliveryTransferEvent
sealed trait DeliveryTransferFaultEvent extends DeliveryTransferEvent {
  def transferId: TransferId
  def nextAttemptEpoch: Long
  def reason: String
  def atMillis: Long
}

object DeliveryTransferEvent {

  final case class TransferPlanned(
      transferId: TransferId,
      processBatchId: ProcessBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      itemCount: Long,
      amountMinor: Long,
      sourceLocation: CustodyLocationRef,
      destLocation: CustodyLocationRef,
      reservationId: CustodyReservationId,
      leaseExpiresAtMillis: Long,
      conveyanceUnitId: Option[ConveyanceUnitId],
      atMillis: Long
  ) extends DeliveryTransferLifecycleEvent

  final case class PlannedTransferAborted(
      transferId: TransferId,
      reason: String,
      atMillis: Long
  ) extends DeliveryTransferLifecycleEvent

  final case class TransferAcquireStarted(
      transferId: TransferId,
      attemptEpoch: Long,
      atMillis: Long
  ) extends DeliveryTransferMovementEvent

  final case class TransferMaterialAcquired(
      transferId: TransferId,
      attemptEpoch: Long,
      atMillis: Long
  ) extends DeliveryTransferMovementEvent

  final case class TransferAcquireFaultRecorded(
      transferId: TransferId,
      nextAttemptEpoch: Long,
      reason: String,
      atMillis: Long
  ) extends DeliveryTransferFaultEvent

  final case class TransferInTransitFaultRecorded(
      transferId: TransferId,
      nextAttemptEpoch: Long,
      reason: String,
      atMillis: Long
  ) extends DeliveryTransferFaultEvent

  final case class TransferReservationLostInTransit(
      transferId: TransferId,
      lostReservationId: CustodyReservationId,
      reason: String,
      atMillis: Long
  ) extends DeliveryTransferMovementEvent

  final case class TransferDivertedReservationBound(
      transferId: TransferId,
      newDestLocation: CustodyLocationRef,
      newReservationId: CustodyReservationId,
      newLeaseExpiresAtMillis: Long,
      divertCount: Long,
      atMillis: Long
  ) extends DeliveryTransferMovementEvent

  final case class TransferDepositStarted(
      transferId: TransferId,
      custodyKey: CustodyKey,
      attemptEpoch: Long,
      atMillis: Long
  ) extends DeliveryTransferMovementEvent

  final case class TransferDepositConfirmed(
      transferId: TransferId,
      attemptEpoch: Long,
      depositReceiptId: String,
      atMillis: Long
  ) extends DeliveryTransferMovementEvent

  final case class TransferDepositFaultRecorded(
      transferId: TransferId,
      nextAttemptEpoch: Long,
      reason: String,
      atMillis: Long
  ) extends DeliveryTransferFaultEvent

  final case class TransferVerificationResolved(
      transferId: TransferId,
      operatorId: String,
      reason: String,
      resolution: TransferVerificationResolution,
      atMillis: Long
  ) extends DeliveryTransferLifecycleEvent
}

/** Statechart-driven hierarchical sum type for `DeliveryTransfer` (`monarch_statecharts.json` Regions 1-3). Illegal
  * cross-stage states (`Planned/Acquiring/Depositing + Unbound`, `Planned/Terminal + VerificationRequired`) are
  * unrepresentable at compile time. Every Statechart `derivedFields` entry is implemented strictly as a pure `def`.
  */
sealed trait DeliveryTransferState {
  def transferId: TransferId
  def custodyStageName: String
  def destBindingName: String
  def verificationStatusName: String
  def attemptEpoch: Long
  def divertCount: Long

  final def holdsCustody: Boolean =
    custodyStageName == DeliveryTransferStageNames.InTransit ||
      custodyStageName == DeliveryTransferStageNames.Depositing

  final def sourceReleased: Boolean =
    custodyStageName == DeliveryTransferStageNames.InTransit ||
      custodyStageName == DeliveryTransferStageNames.Depositing ||
      custodyStageName == DeliveryTransferStageNames.Delivered

  final def isTerminal: Boolean =
    custodyStageName == DeliveryTransferStageNames.Delivered ||
      custodyStageName == DeliveryTransferStageNames.AbortedAtSource

  final def needsReReservation: Boolean =
    custodyStageName == DeliveryTransferStageNames.InTransit &&
      destBindingName == TransferDestBindingNames.Unbound &&
      verificationStatusName == TransferVerificationStatusNames.Clear

  final def canDispatchDeposit: Boolean =
    custodyStageName == DeliveryTransferStageNames.InTransit &&
      destBindingName == TransferDestBindingNames.Reserved &&
      verificationStatusName == TransferVerificationStatusNames.Clear

  def applyEvent(event: DeliveryTransferEvent): DeliveryTransferState
  def toView(driverHookActive: Boolean): DeliveryTransferView
}

object DeliveryTransferState {
  import DeliveryTransferEvent._

  def empty(transferId: TransferId): DeliveryTransferState = Uninitialized(transferId)

  sealed trait ActiveDriverStage extends DeliveryTransferState {
    def info: TransferPlanInfo
    def verification: TransferVerificationState
    def currentDestLocation: CustodyLocationRef
    def updatedAtMillis: Long

    override def transferId: TransferId = info.transferId
    override def verificationStatusName: String = verification.statusName

    protected def resolveVerification(ev: TransferVerificationResolved): DeliveryTransferState = {
      val record = TransferTerminalRecord.ResolvedByVerification(
        operatorId = ev.operatorId,
        reason = ev.reason,
        resolution = ev.resolution,
        completedAtMillis = ev.atMillis
      )
      ev.resolution match {
        case TransferVerificationResolution.ConfirmedDelivered =>
          Delivered(info, currentDestLocation, attemptEpoch, divertCount, record, ev.atMillis)
        case TransferVerificationResolution.ConfirmedReturnedToSource =>
          AbortedAtSource(info, currentDestLocation, attemptEpoch, divertCount, record, ev.atMillis)
      }
    }
  }

  sealed trait TerminalTransferState extends DeliveryTransferState {
    def info: TransferPlanInfo
    def finalDestLocation: CustodyLocationRef
    def completion: TransferTerminalRecord
    def updatedAtMillis: Long

    override def transferId: TransferId = info.transferId
    override def destBindingName: String = TransferDestBindingNames.Unbound
    override def verificationStatusName: String = TransferVerificationStatusNames.Clear

    override def applyEvent(event: DeliveryTransferEvent): DeliveryTransferState = {
      val _ = event
      this
    }

    override def toView(driverHookActive: Boolean): DeliveryTransferView = {
      val _ = driverHookActive
      info.toTransferView(
        custodyStage = custodyStageName,
        destBinding = destBindingName,
        verificationStatus = verificationStatusName,
        driverHookActive = false,
        destLocation = finalDestLocation,
        reservationOpt = None,
        custodyKey = None,
        attemptEpoch = attemptEpoch,
        divertCount = divertCount,
        faultDetail = None,
        terminalRecord = Some(completion),
        updatedAtMillis = updatedAtMillis
      )
    }
  }

  final case class Uninitialized(transferId: TransferId) extends DeliveryTransferState {
    override def custodyStageName: String = DeliveryTransferStageNames.Uninitialized
    override def destBindingName: String = TransferDestBindingNames.Unbound
    override def verificationStatusName: String = TransferVerificationStatusNames.Clear
    override def attemptEpoch: Long = 0L
    override def divertCount: Long = 0L

    override def applyEvent(event: DeliveryTransferEvent): DeliveryTransferState = event match {
      case ev: TransferPlanned =>
        Planned(
          info = TransferPlanInfo(
            transferId = ev.transferId,
            processBatchId = ev.processBatchId,
            workOrderId = ev.workOrderId,
            lotId = ev.lotId,
            itemCount = ev.itemCount,
            amountMinor = ev.amountMinor,
            sourceLocation = ev.sourceLocation,
            conveyanceUnitId = ev.conveyanceUnitId,
            plannedAtMillis = ev.atMillis
          ),
          destination = DestinationReservation(
            destLocation = ev.destLocation,
            reservationId = ev.reservationId,
            leaseExpiresAtMillis = ev.leaseExpiresAtMillis
          ),
          updatedAtMillis = ev.atMillis
        )
      case _: DeliveryTransferLifecycleEvent => this
      case _: DeliveryTransferMovementEvent => this
      case _: DeliveryTransferFaultEvent => this
    }

    override def toView(driverHookActive: Boolean): DeliveryTransferView = {
      val _ = driverHookActive
      DeliveryTransferView(
        transferId = transferId,
        processBatchId = None,
        workOrderId = None,
        lotId = None,
        itemCount = 0L,
        amountMinor = 0L,
        custodyStage = custodyStageName,
        destBinding = destBindingName,
        verificationStatus = verificationStatusName,
        driverHookActive = false,
        sourceLocation = None,
        destLocation = None,
        reservationId = None,
        leaseExpiresAtMillis = None,
        custodyKey = None,
        attemptEpoch = 0L,
        divertCount = 0L,
        conveyanceUnitId = None,
        faultDetail = None,
        terminalRecord = None,
        updatedAtMillis = 0L
      )
    }
  }

  final case class Planned(
      info: TransferPlanInfo,
      destination: DestinationReservation,
      updatedAtMillis: Long
  ) extends DeliveryTransferState {
    override def transferId: TransferId = info.transferId
    override def custodyStageName: String = DeliveryTransferStageNames.Planned
    override def destBindingName: String = TransferDestBindingNames.Reserved
    override def verificationStatusName: String = TransferVerificationStatusNames.Clear
    override def attemptEpoch: Long = 0L
    override def divertCount: Long = 0L

    override def applyEvent(event: DeliveryTransferEvent): DeliveryTransferState = event match {
      case ev: PlannedTransferAborted =>
        AbortedAtSource(
          info = info,
          finalDestLocation = destination.destLocation,
          attemptEpoch = 0L,
          divertCount = 0L,
          completion = TransferTerminalRecord.AbortedBeforeUnload(ev.reason, ev.atMillis),
          updatedAtMillis = ev.atMillis
        )
      case ev: TransferAcquireStarted =>
        Acquiring(
          info = info,
          destination = destination,
          verification = TransferVerificationState.Clear,
          attemptEpoch = ev.attemptEpoch,
          updatedAtMillis = ev.atMillis
        )
      case _: DeliveryTransferLifecycleEvent => this
      case _: DeliveryTransferMovementEvent => this
      case _: DeliveryTransferFaultEvent => this
    }

    override def toView(driverHookActive: Boolean): DeliveryTransferView = {
      val _ = driverHookActive
      info.toTransferView(
        custodyStage = custodyStageName,
        destBinding = destBindingName,
        verificationStatus = verificationStatusName,
        driverHookActive = false,
        destLocation = destination.destLocation,
        reservationOpt = Some(destination),
        custodyKey = None,
        attemptEpoch = 0L,
        divertCount = 0L,
        faultDetail = None,
        terminalRecord = None,
        updatedAtMillis = updatedAtMillis
      )
    }
  }

  final case class Acquiring(
      info: TransferPlanInfo,
      destination: DestinationReservation,
      verification: TransferVerificationState,
      attemptEpoch: Long,
      updatedAtMillis: Long
  ) extends ActiveDriverStage {
    override def custodyStageName: String = DeliveryTransferStageNames.Acquiring
    override def destBindingName: String = TransferDestBindingNames.Reserved
    override def divertCount: Long = 0L
    override def currentDestLocation: CustodyLocationRef = destination.destLocation

    override def applyEvent(event: DeliveryTransferEvent): DeliveryTransferState = event match {
      case ev: TransferMaterialAcquired =>
        InTransit(
          info = info,
          destBinding = TransferDestBinding.Reserved(destination),
          verification = TransferVerificationState.Clear,
          attemptEpoch = attemptEpoch,
          divertCount = 0L,
          updatedAtMillis = ev.atMillis
        )
      case ev: TransferAcquireFaultRecorded =>
        copy(
          verification = TransferVerificationState.VerificationRequired(TransferFaultDetail(ev.reason, ev.atMillis)),
          attemptEpoch = ev.nextAttemptEpoch,
          updatedAtMillis = ev.atMillis
        )
      case ev: TransferVerificationResolved => resolveVerification(ev)
      case _: DeliveryTransferLifecycleEvent => this
      case _: DeliveryTransferMovementEvent => this
      case _: DeliveryTransferFaultEvent => this
    }

    override def toView(driverHookActive: Boolean): DeliveryTransferView =
      info.toTransferView(
        custodyStage = custodyStageName,
        destBinding = destBindingName,
        verificationStatus = verificationStatusName,
        driverHookActive = verification.isClear && driverHookActive,
        destLocation = destination.destLocation,
        reservationOpt = Some(destination),
        custodyKey = None,
        attemptEpoch = attemptEpoch,
        divertCount = 0L,
        faultDetail = verification.faultDetailOpt,
        terminalRecord = None,
        updatedAtMillis = updatedAtMillis
      )
  }

  final case class InTransit(
      info: TransferPlanInfo,
      destBinding: TransferDestBinding,
      verification: TransferVerificationState,
      attemptEpoch: Long,
      divertCount: Long,
      updatedAtMillis: Long
  ) extends ActiveDriverStage {
    override def custodyStageName: String = DeliveryTransferStageNames.InTransit
    override def destBindingName: String = destBinding.name
    override def currentDestLocation: CustodyLocationRef = destBinding.destLocation

    override def applyEvent(event: DeliveryTransferEvent): DeliveryTransferState = event match {
      case ev: DeliveryTransferMovementEvent => applyMovementEvent(ev)
      case ev: TransferInTransitFaultRecorded =>
        copy(
          verification = TransferVerificationState.VerificationRequired(TransferFaultDetail(ev.reason, ev.atMillis)),
          attemptEpoch = ev.nextAttemptEpoch,
          updatedAtMillis = ev.atMillis
        )
      case ev: TransferVerificationResolved => resolveVerification(ev)
      case _: DeliveryTransferLifecycleEvent => this
      case _: DeliveryTransferFaultEvent => this
    }

    private def applyMovementEvent(event: DeliveryTransferMovementEvent): DeliveryTransferState = event match {
      case ev: TransferReservationLostInTransit =>
        copy(
          destBinding = TransferDestBinding.Unbound(destBinding.destLocation, ev.reason, ev.atMillis),
          updatedAtMillis = ev.atMillis
        )
      case ev: TransferDivertedReservationBound =>
        copy(
          destBinding = TransferDestBinding.Reserved(
            DestinationReservation(ev.newDestLocation, ev.newReservationId, ev.newLeaseExpiresAtMillis)
          ),
          divertCount = ev.divertCount,
          updatedAtMillis = ev.atMillis
        )
      case ev: TransferDepositStarted => applyDepositStarted(ev)
      case _: TransferAcquireStarted | _: TransferMaterialAcquired | _: TransferDepositConfirmed => this
    }

    private def applyDepositStarted(ev: TransferDepositStarted): DeliveryTransferState = destBinding match {
      case TransferDestBinding.Reserved(res) =>
        Depositing(
          info = info,
          destination = res,
          custodyKey = ev.custodyKey,
          verification = TransferVerificationState.Clear,
          attemptEpoch = ev.attemptEpoch,
          divertCount = divertCount,
          updatedAtMillis = ev.atMillis
        )
      case _: TransferDestBinding.Unbound => this
    }

    override def toView(driverHookActive: Boolean): DeliveryTransferView =
      info.toTransferView(
        custodyStage = custodyStageName,
        destBinding = destBindingName,
        verificationStatus = verificationStatusName,
        driverHookActive = verification.isClear && driverHookActive,
        destLocation = destBinding.destLocation,
        reservationOpt = destBinding.reservationOpt,
        custodyKey = None,
        attemptEpoch = attemptEpoch,
        divertCount = divertCount,
        faultDetail = verification.faultDetailOpt,
        terminalRecord = None,
        updatedAtMillis = updatedAtMillis
      )
  }

  final case class Depositing(
      info: TransferPlanInfo,
      destination: DestinationReservation,
      custodyKey: CustodyKey,
      verification: TransferVerificationState,
      attemptEpoch: Long,
      divertCount: Long,
      updatedAtMillis: Long
  ) extends ActiveDriverStage {
    override def custodyStageName: String = DeliveryTransferStageNames.Depositing
    override def destBindingName: String = TransferDestBindingNames.Reserved
    override def currentDestLocation: CustodyLocationRef = destination.destLocation

    override def applyEvent(event: DeliveryTransferEvent): DeliveryTransferState = event match {
      case ev: TransferDepositConfirmed =>
        Delivered(
          info = info,
          finalDestLocation = destination.destLocation,
          attemptEpoch = attemptEpoch,
          divertCount = divertCount,
          completion = TransferTerminalRecord.DeliveredByDeposit(ev.depositReceiptId, ev.atMillis),
          updatedAtMillis = ev.atMillis
        )
      case ev: TransferDepositFaultRecorded =>
        copy(
          verification = TransferVerificationState.VerificationRequired(TransferFaultDetail(ev.reason, ev.atMillis)),
          attemptEpoch = ev.nextAttemptEpoch,
          updatedAtMillis = ev.atMillis
        )
      case ev: TransferVerificationResolved => resolveVerification(ev)
      case _: DeliveryTransferLifecycleEvent => this
      case _: DeliveryTransferMovementEvent => this
      case _: DeliveryTransferFaultEvent => this
    }

    override def toView(driverHookActive: Boolean): DeliveryTransferView =
      info.toTransferView(
        custodyStage = custodyStageName,
        destBinding = destBindingName,
        verificationStatus = verificationStatusName,
        driverHookActive = verification.isClear && driverHookActive,
        destLocation = destination.destLocation,
        reservationOpt = Some(destination),
        custodyKey = Some(custodyKey),
        attemptEpoch = attemptEpoch,
        divertCount = divertCount,
        faultDetail = verification.faultDetailOpt,
        terminalRecord = None,
        updatedAtMillis = updatedAtMillis
      )
  }

  final case class Delivered(
      info: TransferPlanInfo,
      finalDestLocation: CustodyLocationRef,
      attemptEpoch: Long,
      divertCount: Long,
      completion: TransferTerminalRecord,
      updatedAtMillis: Long
  ) extends TerminalTransferState {
    override def custodyStageName: String = DeliveryTransferStageNames.Delivered
  }

  final case class AbortedAtSource(
      info: TransferPlanInfo,
      finalDestLocation: CustodyLocationRef,
      attemptEpoch: Long,
      divertCount: Long,
      completion: TransferTerminalRecord,
      updatedAtMillis: Long
  ) extends TerminalTransferState {
    override def custodyStageName: String = DeliveryTransferStageNames.AbortedAtSource
  }
}

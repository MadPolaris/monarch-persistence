package net.imadz.monarch.persistence.readside

import net.imadz.monarch.persistence.custody.{
  CustodyPoolPhaseNames,
  CustodyReBatchPhaseNames,
  CustodySlotStateNames,
  DeliveryTransferStageNames,
  DwellAlertLevel,
  ReBatchVerificationStatusNames,
  TransferVerificationStatusNames
}

/** Single-source P0 §2 registry (rows 66..99: 34 L1 custody/transfer/rebatch events) and canonical read-side vocabulary
  * for Wave 2b4 (`CustodyPool`, `DeliveryTransfer`, `CustodyReBatch`).
  */
object CustodyReadSideConstants {
  // CustodyPool (P0 §2 rows 66..79: 14 events)
  val PoolInitialized: String = "pool.CustodyPoolInitialized.v1"
  val PoolSlotReserved: String = "pool.CustodySlotReserved.v1"
  val PoolReservationRenewed: String = "pool.CustodyReservationRenewed.v1"
  val PoolReservationCancelled: String = "pool.CustodyReservationCancelled.v1"
  val PoolReservationExpired: String = "pool.CustodyReservationExpired.v1"
  val PoolEntryDeposited: String = "pool.CustodyEntryDeposited.v1"
  val PoolEntryWithdrawn: String = "pool.CustodyEntryWithdrawn.v1"
  val PoolEntryLockedForReBatch: String = "pool.CustodyEntryLockedForReBatch.v1"
  val PoolReBatchLockReleased: String = "pool.CustodyReBatchLockReleased.v1"
  val PoolLockedEntryConsumed: String = "pool.CustodyLockedEntryConsumed.v1"
  val PoolDwellAlertEscalated: String = "pool.CustodyDwellAlertEscalated.v1"
  val PoolDrainStarted: String = "pool.CustodyPoolDrainStarted.v1"
  val PoolResumed: String = "pool.CustodyPoolResumed.v1"
  val PoolClosed: String = "pool.CustodyPoolClosed.v1"

  // DeliveryTransfer (P0 §2 rows 80..91: 12 events)
  val XferPlanned: String = "xfer.TransferPlanned.v1"
  val XferPlannedAborted: String = "xfer.PlannedTransferAborted.v1"
  val XferAcquireStarted: String = "xfer.TransferAcquireStarted.v1"
  val XferMaterialAcquired: String = "xfer.TransferMaterialAcquired.v1"
  val XferAcquireFaultRecorded: String = "xfer.TransferAcquireFaultRecorded.v1"
  val XferInTransitFaultRecorded: String = "xfer.TransferInTransitFaultRecorded.v1"
  val XferReservationLostInTransit: String = "xfer.TransferReservationLostInTransit.v1"
  val XferDivertedReservationBound: String = "xfer.TransferDivertedReservationBound.v1"
  val XferDepositStarted: String = "xfer.TransferDepositStarted.v1"
  val XferDepositConfirmed: String = "xfer.TransferDepositConfirmed.v1"
  val XferDepositFaultRecorded: String = "xfer.TransferDepositFaultRecorded.v1"
  val XferVerificationResolved: String = "xfer.TransferVerificationResolved.v1"

  // CustodyReBatch (P0 §2 rows 92..99: 8 events)
  val ReBatchInitiated: String = "rebatch.ReBatchInitiated.v1"
  val ReBatchSourcesLocked: String = "rebatch.ReBatchSourcesLocked.v1"
  val ReBatchSourceLockFailed: String = "rebatch.ReBatchSourceLockFailed.v1"
  val ReBatchLineageCommitted: String = "rebatch.ReBatchLineageCommitted.v1"
  val ReBatchTargetsMaterialized: String = "rebatch.ReBatchTargetsMaterialized.v1"
  val ReBatchLocksCompensated: String = "rebatch.ReBatchLocksCompensated.v1"
  val ReBatchFaultRecorded: String = "rebatch.ReBatchFaultRecorded.v1"
  val ReBatchVerificationResolved: String = "rebatch.ReBatchVerificationResolved.v1"

  val ValidPoolPhases: Set[String] = Set(
    CustodyPoolPhaseNames.Active,
    CustodyPoolPhaseNames.Draining,
    CustodyPoolPhaseNames.Closed
  )

  val ValidSlotStates: Set[String] = Set(
    CustodySlotStateNames.Reserved,
    CustodySlotStateNames.Occupied,
    CustodySlotStateNames.LockedForReBatch
  )

  val ValidDwellAlertLevels: Set[String] = Set(
    DwellAlertLevel.NoneName,
    DwellAlertLevel.WarningName,
    DwellAlertLevel.EscalatedName
  )

  val ValidTransferStages: Set[String] = Set(
    DeliveryTransferStageNames.Planned,
    DeliveryTransferStageNames.Acquiring,
    DeliveryTransferStageNames.InTransit,
    DeliveryTransferStageNames.Depositing,
    DeliveryTransferStageNames.Delivered,
    DeliveryTransferStageNames.AbortedAtSource
  )

  val ValidTransferVerifications: Set[String] = Set(
    TransferVerificationStatusNames.Clear,
    TransferVerificationStatusNames.VerificationRequired
  )

  val ValidReBatchPhases: Set[String] = Set(
    CustodyReBatchPhaseNames.LockingSources,
    CustodyReBatchPhaseNames.CommittingLineage,
    CustodyReBatchPhaseNames.MaterializingTargets,
    CustodyReBatchPhaseNames.CompensatingLocks,
    CustodyReBatchPhaseNames.Completed,
    CustodyReBatchPhaseNames.Aborted
  )

  val ValidReBatchVerifications: Set[String] = Set(
    ReBatchVerificationStatusNames.Clear,
    ReBatchVerificationStatusNames.VerificationRequired
  )

  private val v1: Int = ReadSideConstants.SupportedSchemaVersion

  val AllSpecs: Vector[P0EventSpec] = Vector(
    // CustodyPool (14)
    P0EventSpec(PoolInitialized, AggregateKind.CustodyPool, v1, TimelineLane.Control),
    P0EventSpec(PoolSlotReserved, AggregateKind.CustodyPool, v1, TimelineLane.Physical),
    P0EventSpec(PoolReservationRenewed, AggregateKind.CustodyPool, v1, TimelineLane.Physical),
    P0EventSpec(PoolReservationCancelled, AggregateKind.CustodyPool, v1, TimelineLane.Physical),
    P0EventSpec(PoolReservationExpired, AggregateKind.CustodyPool, v1, TimelineLane.Physical),
    P0EventSpec(PoolEntryDeposited, AggregateKind.CustodyPool, v1, TimelineLane.Physical),
    P0EventSpec(PoolEntryWithdrawn, AggregateKind.CustodyPool, v1, TimelineLane.Physical),
    P0EventSpec(PoolEntryLockedForReBatch, AggregateKind.CustodyPool, v1, TimelineLane.Judgment),
    P0EventSpec(PoolReBatchLockReleased, AggregateKind.CustodyPool, v1, TimelineLane.Judgment),
    P0EventSpec(PoolLockedEntryConsumed, AggregateKind.CustodyPool, v1, TimelineLane.Judgment),
    P0EventSpec(PoolDwellAlertEscalated, AggregateKind.CustodyPool, v1, TimelineLane.Control),
    P0EventSpec(PoolDrainStarted, AggregateKind.CustodyPool, v1, TimelineLane.Control),
    P0EventSpec(PoolResumed, AggregateKind.CustodyPool, v1, TimelineLane.Control),
    P0EventSpec(PoolClosed, AggregateKind.CustodyPool, v1, TimelineLane.Control),
    // DeliveryTransfer (12)
    P0EventSpec(XferPlanned, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferPlannedAborted, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferAcquireStarted, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferMaterialAcquired, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferAcquireFaultRecorded, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferInTransitFaultRecorded, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferReservationLostInTransit, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferDivertedReservationBound, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferDepositStarted, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferDepositConfirmed, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferDepositFaultRecorded, AggregateKind.DeliveryTransfer, v1, TimelineLane.Physical),
    P0EventSpec(XferVerificationResolved, AggregateKind.DeliveryTransfer, v1, TimelineLane.Control),
    // CustodyReBatch (8)
    P0EventSpec(ReBatchInitiated, AggregateKind.CustodyReBatch, v1, TimelineLane.Judgment),
    P0EventSpec(ReBatchSourcesLocked, AggregateKind.CustodyReBatch, v1, TimelineLane.Judgment),
    P0EventSpec(ReBatchSourceLockFailed, AggregateKind.CustodyReBatch, v1, TimelineLane.Judgment),
    P0EventSpec(ReBatchLineageCommitted, AggregateKind.CustodyReBatch, v1, TimelineLane.Judgment),
    P0EventSpec(ReBatchTargetsMaterialized, AggregateKind.CustodyReBatch, v1, TimelineLane.Judgment),
    P0EventSpec(ReBatchLocksCompensated, AggregateKind.CustodyReBatch, v1, TimelineLane.Judgment),
    P0EventSpec(ReBatchFaultRecorded, AggregateKind.CustodyReBatch, v1, TimelineLane.Judgment),
    P0EventSpec(ReBatchVerificationResolved, AggregateKind.CustodyReBatch, v1, TimelineLane.Control)
  )
}

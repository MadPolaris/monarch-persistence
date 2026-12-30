package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._

/** Centralized reject codes for `monarch-readside` projection, invariant validation, and store SPI. */
object ReadSideRejectCodes {
  val ProjectionHalted: String = "PROJECTION_HALTED"
  val ProjectionAlreadyHalted: String = "PROJECTION_ALREADY_HALTED"
  val ProjectionRebuilding: String = "PROJECTION_REBUILDING"
  val ProjectionInvalidEnvelopeIdentity: String = "PROJECTION_INVALID_ENVELOPE_IDENTITY"
  val ProjectionInvalidTimestamp: String = "PROJECTION_INVALID_TIMESTAMP"
  val ProjectionInvalidGlobalSeq: String = "PROJECTION_INVALID_GLOBAL_SEQ"
  val ProjectionInvalidAggregateSeq: String = "PROJECTION_INVALID_AGGREGATE_SEQ"
  val ProjectionTargetEntryNotFound: String = "PROJECTION_TARGET_ENTRY_NOT_FOUND"
  val ProjectionDuplicateEntry: String = "PROJECTION_DUPLICATE_ENTRY"
  val ProjectionStoredFlagConflict: String = "PROJECTION_STORED_FLAG_CONFLICT"
  val ProjectionNegativeItems: String = "PROJECTION_NEGATIVE_ITEMS"
  val ProjectionNegativeAmount: String = "PROJECTION_NEGATIVE_AMOUNT"
  val ProjectionNegativeBytes: String = "PROJECTION_NEGATIVE_BYTES"
  val ProjectionEntityIdentityMismatch: String = "PROJECTION_ENTITY_IDENTITY_MISMATCH"
  val ProjectionZeroItemBatchForbidden: String = "PROJECTION_ZERO_ITEM_BATCH_FORBIDDEN"
  val ProjectionGroupingLotIdMutation: String = "PROJECTION_GROUPING_LOT_ID_MUTATION"
  val ProjectionRebuildOperatorRequired: String = "PROJECTION_REBUILD_OPERATOR_REQUIRED"
  val ProjectionRebuildReasonRequired: String = "PROJECTION_REBUILD_REASON_REQUIRED"
  val ProjectionRebuildAlreadyInProgress: String = "PROJECTION_REBUILD_ALREADY_IN_PROGRESS"
  val ProjectionNotRebuilding: String = "PROJECTION_NOT_REBUILDING"
  val ProjectionReplayVerificationFailed: String = "PROJECTION_REPLAY_VERIFICATION_FAILED"
  val InvalidReadSideSettings: String = "READSIDE_INVALID_SETTINGS"
  val StoreFailure: String = "READSIDE_STORE_FAILURE"
  val InvalidPayloadJson: String = "READSIDE_INVALID_PAYLOAD_JSON"
}

/** Centralized read-side protocol constants, invariant codes, and canonical vocabulary. */
object ReadSideConstants {
  val SupportedSchemaVersion: Int = 1
  val FatalHaltSeverity: String = "FATAL_HALT"
  val UnknownEventTypeCode: String = "UNKNOWN_EVENT_TYPE"
  val SequenceGapCode: String = "SEQUENCE_GAP"

  val InvariantI1: String = "I-1"
  val InvariantI2: String = "I-2"
  val InvariantI3: String = "I-3"
  val InvariantI4: String = "I-4"
  val InvariantI5: String = "I-5"
  val InvariantI6: String = "I-6"
  val InvariantI7: String = "I-7"
  val InvariantI8: String = "I-8"
  val InvariantI9: String = "I-9"
  val InvariantI10: String = "I-10"
  val InvariantI11: String = "I-11"

  val ControlPlaneSingletonId: String = "control-plane"
  val PercentScale: Double = 100.0
  val MillisPerDay: Long = 86400000L

  val PhaseActive: String = "Active"
  val PhaseHeld: String = "Held"
  val PhaseTerminal: String = "Terminal"
  val PhaseTombstoned: String = "Tombstoned"

  val BarrierPhaseActive: String = "Active"
  val BarrierPhaseStuck: String = "Stuck"
  val BarrierPhaseEscalated: String = "Escalated"

  val EscalationNormal: String = "Normal"
  val EscalationRemind15m: String = "Remind15m"
  val EscalationEscalated60m: String = "Escalated60m"

  val FeederBlockedNone: String = "None"
  val FeederBlockedConwip: String = "Conwip"
  val FeederBlockedFirstAreaFull: String = "FirstAreaFull"
  val FeederBlockedStarved: String = "Starved"

  val ExecIdle: String = "Idle"
  val ExecPreparing: String = "Preparing"
  val ExecReady: String = "Ready"
  val ExecStarting: String = "Starting"
  val ExecRunning: String = "Running"
  val ExecPausing: String = "Pausing"
  val ExecPaused: String = "Paused"
  val ExecResuming: String = "Resuming"
  val ExecStopping: String = "Stopping"
  val ExecAborting: String = "Aborting"

  val OccAvailable: String = "Available"
  val OccOccupied: String = "Occupied"
  val OccStoppedAwaitingUnload: String = "StoppedAwaitingUnload"
  val OccPostConditioning: String = "PostConditioning"

  val MaintenanceNormal: String = "Normal"
  val MaintenanceDraining: String = "Draining"

  val BranchStatusActive: String = "Active"
  val BranchStatusWaitingJoin: String = "WaitingJoin"
  val BranchStatusHeld: String = "Held"
  val BranchStatusCompleted: String = "Completed"
  val BranchStatusFailed: String = "Failed"
  val BranchStatusUncertain: String = "Uncertain"

  val OutcomeDispatched: String = "Dispatched"
  val OutcomeBusinessRejected: String = "BusinessRejected"
  val OutcomeNotAccepted: String = "NotAccepted"
  val OutcomeStarved: String = "Starved"

  val SettlementCompleted: String = "Completed"
  val SettlementFailed: String = "Failed"
  val SettlementUncertain: String = "Uncertain"

  val ResolutionConfirmedNotStarted: String = "ConfirmedNotStarted"
  val ResolutionConfirmedStoppedAwaitingUnload: String = "ConfirmedStoppedAwaitingUnload"

  val DecisionTimeoutReasonCode: String = "DECISION_TIMEOUT"
  val DecisionPointTimeoutReasonCode: String = "DECISION_POINT_TIMEOUT"
  val BreakpointReasonCode: String = "BREAKPOINT"
  val DefaultBreakpointJudgeId: String = "breakpoint"
  val DefaultBreakpointRuleVersion: String = "v1"

  val ActionRedispatchInArea: String = "RedispatchInArea"
  val ActionHoldForVerification: String = "HoldForVerification"
  val ActionReleaseAndReturnSameStep: String = "ReleaseAndReturnSameStep"

  val ValidWorkOrderPhases: Set[String] =
    Set(PhaseActive, PhaseHeld, PhaseTerminal, PhaseTombstoned)

  val ValidLotPhases: Set[String] =
    Set(PhaseActive, PhaseHeld, PhaseTerminal, PhaseTombstoned)

  val ValidFeederBlockedBy: Set[String] =
    Set(FeederBlockedNone, FeederBlockedConwip, FeederBlockedFirstAreaFull, FeederBlockedStarved)

  val ValidEscalationStates: Set[String] =
    Set(EscalationNormal, EscalationRemind15m, EscalationEscalated60m)

  val ValidExecutionStates: Set[String] =
    Set(
      ExecIdle,
      ExecPreparing,
      ExecReady,
      ExecStarting,
      ExecRunning,
      ExecPausing,
      ExecPaused,
      ExecResuming,
      ExecStopping,
      ExecAborting
    )

  val ValidOccupancyPhases: Set[String] =
    Set(OccAvailable, OccOccupied, OccStoppedAwaitingUnload, OccPostConditioning)

  val ValidMaintenanceModes: Set[String] =
    Set(MaintenanceNormal, MaintenanceDraining)

  val ValidLifecycleCapabilities: Set[String] =
    LifecycleCommandKind.all.map(_.toString)

  val ValidBarrierPhases: Set[String] =
    Set(BarrierPhaseActive, BarrierPhaseStuck, BarrierPhaseEscalated)

  val ValidBranchStatuses: Set[String] =
    Set(
      BranchStatusActive,
      BranchStatusWaitingJoin,
      BranchStatusHeld,
      BranchStatusCompleted,
      BranchStatusFailed,
      BranchStatusUncertain
    )

  val ValidSettlementClasses: Set[String] =
    Set(SettlementCompleted, SettlementFailed, SettlementUncertain)

  val ValidManualSettlementClasses: Set[String] =
    Set(SettlementCompleted, SettlementFailed, SettlementUncertain)

  val ValidFeederOutcomes: Set[String] =
    Set(OutcomeDispatched, OutcomeBusinessRejected, OutcomeNotAccepted, OutcomeStarved)

  val ValidPrepareFailureActions: Set[String] =
    Set(ActionRedispatchInArea, ActionHoldForVerification, ActionReleaseAndReturnSameStep)

  val ValidVerificationResolutions: Set[String] =
    Set(ResolutionConfirmedNotStarted, ResolutionConfirmedStoppedAwaitingUnload)
}

/** Canonical 3-lane timeline enum (P0 §1.5 & Plan §4.4). */
sealed trait TimelineLane {
  def name: String
}

object TimelineLane {
  val PhysicalName: String = "PHYSICAL"
  val JudgmentName: String = "JUDGMENT"
  val ControlName: String = "CONTROL"

  case object Physical extends TimelineLane { val name: String = PhysicalName }
  case object Judgment extends TimelineLane { val name: String = JudgmentName }
  case object Control extends TimelineLane { val name: String = ControlName }

  def parse(raw: String): Option[TimelineLane] = raw match {
    case PhysicalName => Some(Physical)
    case JudgmentName => Some(Judgment)
    case ControlName => Some(Control)
    case _ => None
  }
}

/** Canonical 8 aggregate kinds in P0 §2. */
sealed trait AggregateKind {
  def name: String
}

object AggregateKind {
  val WorkOrderName: String = "WorkOrder"
  val LotName: String = "Lot"
  val EquipmentManagerName: String = "EquipmentManager"
  val EquipmentHostName: String = "EquipmentHost"
  val ControlPlaneName: String = "ControlPlane"
  val CustodyPoolName: String = "CustodyPool"
  val DeliveryTransferName: String = "DeliveryTransfer"
  val CustodyReBatchName: String = "CustodyReBatch"

  case object WorkOrder extends AggregateKind { val name: String = WorkOrderName }
  case object Lot extends AggregateKind { val name: String = LotName }
  case object EquipmentManager extends AggregateKind { val name: String = EquipmentManagerName }
  case object EquipmentHost extends AggregateKind { val name: String = EquipmentHostName }
  case object ControlPlane extends AggregateKind { val name: String = ControlPlaneName }
  case object CustodyPool extends AggregateKind { val name: String = CustodyPoolName }
  case object DeliveryTransfer extends AggregateKind { val name: String = DeliveryTransferName }
  case object CustodyReBatch extends AggregateKind { val name: String = CustodyReBatchName }

  def parse(raw: String): Option[AggregateKind] = raw match {
    case WorkOrderName => Some(WorkOrder)
    case LotName => Some(Lot)
    case EquipmentManagerName => Some(EquipmentManager)
    case EquipmentHostName => Some(EquipmentHost)
    case ControlPlaneName => Some(ControlPlane)
    case CustodyPoolName => Some(CustodyPool)
    case DeliveryTransferName => Some(DeliveryTransfer)
    case CustodyReBatchName => Some(CustodyReBatch)
    case _ => None
  }
}

/** Registration descriptor for one versioned P0 §2 event. */
final case class P0EventSpec(
    eventType: String,
    aggregateKind: AggregateKind,
    schemaVersion: Int,
    defaultLane: TimelineLane
)

/** Single-source registry of all 63 versioned events in P0 §2 (rows 1..63). */
object P0EventRegistry {
  // WorkOrder (rows 1..5)
  val WoWorkOrderActivated: String = "wo.WorkOrderActivated.v1"
  val WoWorkOrderPhaseChanged: String = "wo.WorkOrderPhaseChanged.v1"
  val WoWorkOrderTombstoned: String = "wo.WorkOrderTombstoned.v1"
  val WoFeederCursorAdvanced: String = "wo.FeederCursorAdvanced.v1"
  val WoWorkOrderConwipUpdated: String = "wo.WorkOrderConwipUpdated.v1"

  // Lot (rows 6..19)
  val LotInitialized: String = "lot.LotInitialized.v1"
  val LotProcessBatchDispatched: String = "lot.ProcessBatchDispatched.v1"
  val LotFeedbackSettled: String = "lot.FeedbackSettled.v1"
  val LotHeld: String = "lot.LotHeld.v1"
  val LotHoldReleased: String = "lot.LotHoldReleased.v1"
  val LotBreakpointDispatchParked: String = "lot.BreakpointDispatchParked.v1"
  val LotBreakpointDispatchReleased: String = "lot.BreakpointDispatchReleased.v1"
  val LotBreakpointDispositionApplied: String = "lot.BreakpointDispositionApplied.v1"
  val LotTokenAwaitingMarked: String = "lot.LotTokenAwaitingMarked.v1"
  val LotTokenUpdated: String = "lot.LotTokenUpdated.v1"
  val LotSplit: String = "lot.LotSplit.v1"
  val LotJoined: String = "lot.LotJoined.v1"
  val LotJoinWaitRecorded: String = "lot.LotJoinWaitRecorded.v1"
  val LotReworkLooped: String = "lot.LotReworkLooped.v1"

  // EquipmentManager (rows 20..26, 64..65)
  val AreaBatchRegistered: String = "area.AreaBatchRegistered.v1"
  val AreaBatchUnregistered: String = "area.AreaBatchUnregistered.v1"
  val AreaGroupingLoaded: String = "area.AreaGroupingLoaded.v1"
  val AreaBatchPulled: String = "area.AreaBatchPulled.v1"
  val AreaPrepareFailedAccounted: String = "area.AreaPrepareFailedAccounted.v1"
  val AreaCapacityReleased: String = "area.AreaCapacityReleased.v1"
  val AreaGenerationSynced: String = "area.AreaGenerationSynced.v1"
  val AreaMaintenanceDrainStarted: String = "area.AreaMaintenanceDrainStarted.v1"
  val AreaMaintenanceResumed: String = "area.AreaMaintenanceResumed.v1"

  // EquipmentHost (rows 27..51)
  val HostAuthoritativeGenerationUpdated: String = "host.AuthoritativeGenerationUpdated.v1"
  val HostPrepareRequested: String = "host.PrepareRequested.v1"
  val HostPrepareSucceeded: String = "host.PrepareSucceeded.v1"
  val HostPrepareRejected: String = "host.PrepareRejected.v1"
  val HostStartRequested: String = "host.StartRequested.v1"
  val HostStarted: String = "host.Started.v1"
  val HostStartFailed: String = "host.StartFailed.v1"
  val HostPauseRequested: String = "host.PauseRequested.v1"
  val HostPaused: String = "host.Paused.v1"
  val HostPauseFailed: String = "host.PauseFailed.v1"
  val HostResumeRequested: String = "host.ResumeRequested.v1"
  val HostResumed: String = "host.Resumed.v1"
  val HostResumeFailed: String = "host.ResumeFailed.v1"
  val HostGracefulStopRequested: String = "host.GracefulStopRequested.v1"
  val HostGracefulStopFailed: String = "host.GracefulStopFailed.v1"
  val HostAbortRequested: String = "host.AbortRequested.v1"
  val HostAbortFailed: String = "host.AbortFailed.v1"
  val HostTransitionTimedOutRecorded: String = "host.TransitionTimedOutRecorded.v1"
  val HostProcessingCompletedRecorded: String = "host.ProcessingCompletedRecorded.v1"
  val HostHeartbeatLostRecorded: String = "host.HeartbeatLostRecorded.v1"
  val HostMaterialDepartedRecorded: String = "host.MaterialDepartedRecorded.v1"
  val HostPostConditioningCompletedRecorded: String = "host.PostConditioningCompletedRecorded.v1"
  val HostFeedbackAcked: String = "host.FeedbackAcked.v1"
  val HostPassivationRecorded: String = "host.PassivationRecorded.v1"
  val HostVerificationResolved: String = "host.VerificationResolved.v1"

  // ControlPlane (rows 52..63)
  val CpRotationInitiated: String = "cp.RotationInitiated.v1"
  val CpAreaRotationAckRecorded: String = "cp.AreaRotationAckRecorded.v1"
  val CpRotationStuckMarked: String = "cp.RotationStuckMarked.v1"
  val CpRotationEscalated: String = "cp.RotationEscalated.v1"
  val CpRotationCommitted: String = "cp.RotationCommitted.v1"
  val CpRotationSuperseded: String = "cp.RotationSuperseded.v1"
  val CpRotationBarrierUnlockedManually: String = "cp.RotationBarrierUnlockedManually.v1"
  val CpExcludedAreaRejoined: String = "cp.ExcludedAreaRejoined.v1"
  val CpTokenIssuedAudit: String = "cp.TokenIssuedAudit.v1"
  val CpBreakpointPolicyUpserted: String = "cp.BreakpointPolicyUpserted.v1"
  val CpBreakpointPolicyRemoved: String = "cp.BreakpointPolicyRemoved.v1"
  val CpBreakpointWaitEscalated: String = "cp.BreakpointWaitEscalated.v1"

  private val v1: Int = ReadSideConstants.SupportedSchemaVersion

  val AllSpecs: Vector[P0EventSpec] = Vector(
    // WorkOrder (5)
    P0EventSpec(WoWorkOrderActivated, AggregateKind.WorkOrder, v1, TimelineLane.Judgment),
    P0EventSpec(WoWorkOrderPhaseChanged, AggregateKind.WorkOrder, v1, TimelineLane.Judgment),
    P0EventSpec(WoWorkOrderTombstoned, AggregateKind.WorkOrder, v1, TimelineLane.Judgment),
    P0EventSpec(WoFeederCursorAdvanced, AggregateKind.WorkOrder, v1, TimelineLane.Judgment),
    P0EventSpec(WoWorkOrderConwipUpdated, AggregateKind.WorkOrder, v1, TimelineLane.Judgment),
    // Lot (14)
    P0EventSpec(LotInitialized, AggregateKind.Lot, v1, TimelineLane.Judgment),
    P0EventSpec(LotProcessBatchDispatched, AggregateKind.Lot, v1, TimelineLane.Judgment),
    P0EventSpec(LotFeedbackSettled, AggregateKind.Lot, v1, TimelineLane.Judgment),
    P0EventSpec(LotHeld, AggregateKind.Lot, v1, TimelineLane.Judgment),
    P0EventSpec(LotHoldReleased, AggregateKind.Lot, v1, TimelineLane.Control),
    P0EventSpec(LotBreakpointDispatchParked, AggregateKind.Lot, v1, TimelineLane.Control),
    P0EventSpec(LotBreakpointDispatchReleased, AggregateKind.Lot, v1, TimelineLane.Control),
    P0EventSpec(LotBreakpointDispositionApplied, AggregateKind.Lot, v1, TimelineLane.Control),
    P0EventSpec(LotTokenAwaitingMarked, AggregateKind.Lot, v1, TimelineLane.Control),
    P0EventSpec(LotTokenUpdated, AggregateKind.Lot, v1, TimelineLane.Control),
    P0EventSpec(LotSplit, AggregateKind.Lot, v1, TimelineLane.Judgment),
    P0EventSpec(LotJoined, AggregateKind.Lot, v1, TimelineLane.Judgment),
    P0EventSpec(LotJoinWaitRecorded, AggregateKind.Lot, v1, TimelineLane.Judgment),
    P0EventSpec(LotReworkLooped, AggregateKind.Lot, v1, TimelineLane.Judgment),
    // EquipmentManager (9)
    P0EventSpec(AreaBatchRegistered, AggregateKind.EquipmentManager, v1, TimelineLane.Physical),
    P0EventSpec(AreaBatchUnregistered, AggregateKind.EquipmentManager, v1, TimelineLane.Physical),
    P0EventSpec(AreaGroupingLoaded, AggregateKind.EquipmentManager, v1, TimelineLane.Physical),
    P0EventSpec(AreaBatchPulled, AggregateKind.EquipmentManager, v1, TimelineLane.Physical),
    P0EventSpec(AreaPrepareFailedAccounted, AggregateKind.EquipmentManager, v1, TimelineLane.Physical),
    P0EventSpec(AreaCapacityReleased, AggregateKind.EquipmentManager, v1, TimelineLane.Physical),
    P0EventSpec(AreaGenerationSynced, AggregateKind.EquipmentManager, v1, TimelineLane.Control),
    P0EventSpec(AreaMaintenanceDrainStarted, AggregateKind.EquipmentManager, v1, TimelineLane.Control),
    P0EventSpec(AreaMaintenanceResumed, AggregateKind.EquipmentManager, v1, TimelineLane.Control),
    // EquipmentHost (25)
    P0EventSpec(HostAuthoritativeGenerationUpdated, AggregateKind.EquipmentHost, v1, TimelineLane.Control),
    P0EventSpec(HostPrepareRequested, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostPrepareSucceeded, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostPrepareRejected, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostStartRequested, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostStarted, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostStartFailed, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostPauseRequested, AggregateKind.EquipmentHost, v1, TimelineLane.Control),
    P0EventSpec(HostPaused, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostPauseFailed, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostResumeRequested, AggregateKind.EquipmentHost, v1, TimelineLane.Control),
    P0EventSpec(HostResumed, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostResumeFailed, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostGracefulStopRequested, AggregateKind.EquipmentHost, v1, TimelineLane.Control),
    P0EventSpec(HostGracefulStopFailed, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostAbortRequested, AggregateKind.EquipmentHost, v1, TimelineLane.Control),
    P0EventSpec(HostAbortFailed, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostTransitionTimedOutRecorded, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostProcessingCompletedRecorded, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostHeartbeatLostRecorded, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostMaterialDepartedRecorded, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostPostConditioningCompletedRecorded, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostFeedbackAcked, AggregateKind.EquipmentHost, v1, TimelineLane.Judgment),
    P0EventSpec(HostPassivationRecorded, AggregateKind.EquipmentHost, v1, TimelineLane.Physical),
    P0EventSpec(HostVerificationResolved, AggregateKind.EquipmentHost, v1, TimelineLane.Control),
    // ControlPlane (12)
    P0EventSpec(CpRotationInitiated, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpAreaRotationAckRecorded, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpRotationStuckMarked, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpRotationEscalated, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpRotationCommitted, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpRotationSuperseded, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpRotationBarrierUnlockedManually, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpExcludedAreaRejoined, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpTokenIssuedAudit, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpBreakpointPolicyUpserted, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpBreakpointPolicyRemoved, AggregateKind.ControlPlane, v1, TimelineLane.Control),
    P0EventSpec(CpBreakpointWaitEscalated, AggregateKind.ControlPlane, v1, TimelineLane.Control)
  ) ++ CustodyReadSideConstants.AllSpecs

  val ByEventType: Map[String, P0EventSpec] =
    AllSpecs.map(s => s.eventType -> s).toMap

  def lookup(eventType: String): Option[P0EventSpec] =
    ByEventType.get(eventType)

  def isKnown(eventType: String): Boolean =
    ByEventType.contains(eventType)

  def isSchemaSupported(schemaVersion: Int): Boolean =
    schemaVersion == ReadSideConstants.SupportedSchemaVersion
}

/** Canonical projection envelope aligned with P0 §4.1 (`R-21` / `R-22`). Wraps the 5 canonical Protobuf-persisted
  * write-side Event ADTs directly via `JournalEventPayload` (zero `payloadJson`, zero mirror event classes, zero string
  * event routing).
  */
final case class ProjectionEnvelope(
    globalSeq: Long,
    persistenceId: String,
    sequenceNr: Long,
    correlationId: String,
    aggregateKind: AggregateKind,
    aggregateId: String,
    schemaVersion: Int,
    occurredAtMillis: Long,
    operatorId: Option[String],
    reason: Option[String],
    payload: JournalEventPayload
) {
  def eventType: String = payload.eventType
  def aggregateType: String = aggregateKind.name
  def hasValidIdentity: Boolean =
    persistenceId.trim.nonEmpty &&
      correlationId.trim.nonEmpty &&
      aggregateId.trim.nonEmpty
}

/** Typed JDBC SQL dialect sourced from `wave_2b2.runtime-binding.json#readside.store.dialect` (`R-21` / `R-23`). */
sealed trait JdbcSqlDialect {
  def name: String
  def akkaProjectionDialect: String
  def slickProfile: String
  def jdbcDriverClass: String
}

object JdbcSqlDialect {
  case object H2 extends JdbcSqlDialect {
    val name: String = "h2-jdbc"
    val akkaProjectionDialect: String = "h2-dialect"
    val slickProfile: String = "slick.jdbc.H2Profile$"
    val jdbcDriverClass: String = "org.h2.Driver"
  }

  case object Postgres extends JdbcSqlDialect {
    val name: String = "postgresql"
    val akkaProjectionDialect: String = "postgres-dialect"
    val slickProfile: String = "slick.jdbc.PostgresProfile$"
    val jdbcDriverClass: String = "org.postgresql.Driver"
  }

  def parse(raw: String): Option[JdbcSqlDialect] = raw.trim.toLowerCase match {
    case "h2-jdbc" | "h2" => Some(H2)
    case "postgresql" | "postgres" => Some(Postgres)
    case _ => None
  }
}

/** Validated, fully parameterized settings for `monarch-readside` Akka Projection JDBC & H2/PostgreSQL store (§9.3 /
  * `R-21` / `R-23`). Defaults match `wave_2b2.runtime-binding.json#readside.store`.
  */
sealed abstract case class ReadSideProjectionSettings private (
    timelineRetentionDays: Int,
    batchCommitSize: Int,
    jdbcConnectionTimeoutMillis: Int,
    maxTokenAuditRetained: Int,
    jdbcPoolMaxSize: Int,
    jdbcDialect: JdbcSqlDialect
) {
  def timelineRetentionMillis: Long =
    timelineRetentionDays.toLong * ReadSideConstants.MillisPerDay
}

object ReadSideProjectionSettings {
  val DefaultJdbcPoolMaxSize: Int = 4

  def create(
      timelineRetentionDays: Int,
      batchCommitSize: Int,
      jdbcConnectionTimeoutMillis: Int,
      maxTokenAuditRetained: Int,
      jdbcPoolMaxSize: Int = DefaultJdbcPoolMaxSize,
      jdbcDialect: JdbcSqlDialect = JdbcSqlDialect.Postgres
  ): Either[RejectCode, ReadSideProjectionSettings] =
    for {
      _ <- requirePositive("timelineRetentionDays", timelineRetentionDays)
      _ <- requirePositive("batchCommitSize", batchCommitSize)
      _ <- requirePositive("jdbcConnectionTimeoutMillis", jdbcConnectionTimeoutMillis)
      _ <- requirePositive("maxTokenAuditRetained", maxTokenAuditRetained)
      _ <- requirePositive("jdbcPoolMaxSize", jdbcPoolMaxSize)
    } yield new ReadSideProjectionSettings(
      timelineRetentionDays = timelineRetentionDays,
      batchCommitSize = batchCommitSize,
      jdbcConnectionTimeoutMillis = jdbcConnectionTimeoutMillis,
      maxTokenAuditRetained = maxTokenAuditRetained,
      jdbcPoolMaxSize = jdbcPoolMaxSize,
      jdbcDialect = jdbcDialect
    ) {}

  private def requirePositive(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${ReadSideRejectCodes.InvalidReadSideSettings}:$name"))
}

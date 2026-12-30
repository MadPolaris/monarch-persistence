package net.imadz.monarch.persistence.readside

import org.scalatest.Suites
import play.api.libs.json.{Json, OFormat}

import java.io.{BufferedReader, BufferedWriter, InputStreamReader, OutputStreamWriter}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.{Callable, Executors, TimeUnit}

/** Single-source Node bridge invoking the real TypeScript `monitor-ui/src/state/monitorStateMachine.ts` via
  * `monitor-ui/src/bridge/earsContractCli.ts` for all 6 locked `MonitorUi*EarsContractSpec` suites (zero duplicate
  * Scala UI state-machine logic; fail-closed non-optional response schema & bounded read timeout).
  */
private[readside] object MonitorUiNodeBridge {

  private val ReadTimeoutSeconds: Long = 15L

  /** Request state payload (optional fields correspond to slices that omit orthogonal fields). */
  final case class RequestStatePayload(
      authzMode: String,
      availableUnits: Long,
      bandwidthEncoding: Option[String],
      busyUnits: Long,
      connectionState: String,
      conservationDeltaAmountMinor: Option[Long],
      conservationDeltaItems: Option[Long],
      conservationRedAlert: Option[Boolean],
      controlChannelEnabled: Boolean,
      conwipActiveWipItems: Long,
      dataSourceMode: String,
      escalationAlertLevel: Option[String],
      inFlightItems: Long,
      liveBadgeVisible: Boolean,
      pendingBreakpointItems: Long,
      replayBadgeVisible: Boolean,
      replaySeq: Long,
      timelineAxisMode: Option[String],
      totalUnits: Long,
      uncertainHeldItems: Long
  )

  /** Strict fail-closed response state payload — ALL 20 MonitorUiState fields MUST be present (zero `.getOrElse`). */
  final case class FullBridgeStatePayload(
      authzMode: String,
      availableUnits: Long,
      bandwidthEncoding: String,
      busyUnits: Long,
      connectionState: String,
      conservationDeltaAmountMinor: Long,
      conservationDeltaItems: Long,
      conservationRedAlert: Boolean,
      controlChannelEnabled: Boolean,
      conwipActiveWipItems: Long,
      dataSourceMode: String,
      escalationAlertLevel: String,
      inFlightItems: Long,
      liveBadgeVisible: Boolean,
      pendingBreakpointItems: Long,
      replayBadgeVisible: Boolean,
      replaySeq: Long,
      timelineAxisMode: String,
      totalUnits: Long,
      uncertainHeldItems: Long
  )

  final case class BridgeOutcomePayload(
      kind: String,
      code: Option[String],
      target: Option[String],
      value: Option[String]
  )

  final case class BridgeResponsePayload(
      before: FullBridgeStatePayload,
      outcome: BridgeOutcomePayload,
      after: FullBridgeStatePayload
  )

  final case class SwitchModeBridgeReq(
      slice: String,
      state: RequestStatePayload,
      modeAction: String,
      targetReplaySeq: Long,
      controlTokenValid: Boolean,
      controlTokenRoleMatches: Boolean
  )

  final case class ApplyPatchBridgeReq(
      slice: String,
      state: RequestStatePayload,
      patchConnection: String,
      patchSourceMatchesMode: Boolean,
      zeroItemBatchPresent: Boolean,
      historyTimestampSynthesized: Boolean,
      autoReleaseAttempted: Boolean,
      patchDeltaItems: Long,
      patchDeltaAmountMinor: Long,
      patchInFlightItems: Long,
      patchUncertainHeldItems: Long,
      patchPendingBreakpointItems: Long,
      patchActiveWipItems: Long,
      patchTotalUnits: Long,
      patchAvailableUnits: Long,
      patchBusyUnits: Long,
      patchEscalationLevel: String
  )

  final case class SubmitControlBridgeReq(
      slice: String,
      state: RequestStatePayload,
      actionKind: String,
      operatorPresent: Boolean,
      reasonPresent: Boolean,
      targetEntryExists: Boolean,
      identityMatches: Boolean,
      storedHoldIsBreakpoint: Boolean
  )

  final case class SubmitEquipmentControlBridgeReq(
      slice: String,
      state: RequestStatePayload,
      equipActionKind: String,
      operatorPresent: Boolean,
      reasonPresent: Boolean,
      targetEntryExists: Boolean,
      identityMatches: Boolean,
      capabilitySupported: Boolean,
      equipmentStateEligible: Boolean,
      verificationResolutionValid: Boolean
  )

  final case class ConfigureSplitMergeBridgeReq(
      slice: String,
      state: RequestStatePayload,
      targetAxis: String,
      targetEncoding: String,
      dualEncodingRequested: Boolean,
      crossWoMergeEdgeRequested: Boolean,
      targetEntryExists: Boolean,
      lotIdMatches: Boolean,
      branchCount: Long
  )

  final case class RenderSpatialCustodyBridgeReq(
      slice: String,
      state: RequestStatePayload,
      patchSourceMatchesMode: Boolean,
      spatialViolationActive: Boolean,
      spatialEquipmentQueuedItems: Long,
      spatialEquipmentActiveItems: Long,
      spatialCustodyPoolItems: Long,
      spatialInTransitItems: Long,
      poolMaxBatchSlots: Long,
      poolMaxTotalItems: Long,
      poolOccupiedSlots: Long,
      poolReservedSlots: Long,
      poolOccupiedItems: Long,
      poolReservedItems: Long,
      routeInFlightBadgeItems: Long,
      activeInFlightNodeItems: Long,
      busyUnitContextComplete: Boolean,
      busyUnitActiveItemCount: Long,
      highlightLotRequested: Boolean,
      highlightLotExists: Boolean
  )

  implicit val requestStateFormat: OFormat[RequestStatePayload] = Json.format[RequestStatePayload]
  implicit val fullBridgeStateFormat: OFormat[FullBridgeStatePayload] = Json.format[FullBridgeStatePayload]
  implicit val bridgeOutcomeFormat: OFormat[BridgeOutcomePayload] = Json.format[BridgeOutcomePayload]
  implicit val bridgeResponseFormat: OFormat[BridgeResponsePayload] = Json.format[BridgeResponsePayload]
  implicit val switchModeReqFormat: OFormat[SwitchModeBridgeReq] = Json.format[SwitchModeBridgeReq]
  implicit val applyPatchReqFormat: OFormat[ApplyPatchBridgeReq] = Json.format[ApplyPatchBridgeReq]
  implicit val submitControlReqFormat: OFormat[SubmitControlBridgeReq] = Json.format[SubmitControlBridgeReq]
  implicit val submitEquipControlReqFormat: OFormat[SubmitEquipmentControlBridgeReq] =
    Json.format[SubmitEquipmentControlBridgeReq]
  implicit val configureSmReqFormat: OFormat[ConfigureSplitMergeBridgeReq] = Json.format[ConfigureSplitMergeBridgeReq]
  implicit val renderSpatialCustodyReqFormat: OFormat[RenderSpatialCustodyBridgeReq] =
    Json.format[RenderSpatialCustodyBridgeReq]

  private val monitorUiDir: Path = {
    val direct = Paths.get("monitor-ui").toAbsolutePath.normalize()
    if (Files.isDirectory(direct)) direct
    else Paths.get("monarch-persistence", "monitor-ui").toAbsolutePath.normalize()
  }

  private val tsxBin: Path = monitorUiDir.resolve("node_modules/.bin/tsx")
  private val cliEntry: Path = monitorUiDir.resolve("src/bridge/earsContractCli.ts")

  private final class PersistentClient {
    if (!Files.isExecutable(tsxBin)) {
      throw new IllegalStateException(
        s"MonitorUi Node bridge binary missing or not executable: $tsxBin (run npm --prefix monitor-ui install)"
      )
    }
    if (!Files.isRegularFile(cliEntry)) {
      throw new IllegalStateException(s"MonitorUi Node bridge entrypoint missing: $cliEntry")
    }

    private val proc: Process = {
      val pb = new ProcessBuilder(tsxBin.toString, cliEntry.toString)
      pb.directory(monitorUiDir.toFile)
      pb.redirectError(ProcessBuilder.Redirect.INHERIT)
      pb.start()
    }
    private val writer = new BufferedWriter(new OutputStreamWriter(proc.getOutputStream, UTF_8))
    private val reader = new BufferedReader(new InputStreamReader(proc.getInputStream, UTF_8))
    private val readExecutor = Executors.newSingleThreadExecutor { r =>
      val t = new Thread(r, "monitor-ui-tck-bridge-reader")
      t.setDaemon(true)
      t
    }

    sys.addShutdownHook {
      val _ = scala.util.Try {
        writer.close()
        proc.destroyForcibly()
        readExecutor.shutdownNow()
      }
    }

    def roundTrip(requestJson: String): BridgeResponsePayload = synchronized {
      writer.write(requestJson)
      writer.newLine()
      writer.flush()
      val future = readExecutor.submit(new Callable[String] {
        override def call(): String = reader.readLine()
      })
      val rawLine =
        try Option(future.get(ReadTimeoutSeconds, TimeUnit.SECONDS))
        catch {
          case e: Exception =>
            val _ = future.cancel(true)
            val alive = proc.isAlive
            val exitInfo = if (alive) "alive" else s"exitCode=${proc.exitValue()}"
            throw new IllegalStateException(
              s"MonitorUi Node bridge read failed ($exitInfo): ${e.getMessage}",
              e
            )
        }
      val line = rawLine.getOrElse {
        val exitInfo = if (proc.isAlive) "alive" else s"exitCode=${proc.exitValue()}"
        throw new IllegalStateException(s"MonitorUi Node bridge closed unexpectedly ($exitInfo)")
      }
      Json
        .parse(line)
        .validate[BridgeResponsePayload]
        .fold(
          errs => throw new IllegalStateException(s"Invalid bridge response: $line | $errs"),
          identity
        )
    }
  }

  private lazy val client: PersistentClient = new PersistentClient()

  def call[A](req: A)(implicit writes: play.api.libs.json.Writes[A]): BridgeResponsePayload =
    client.roundTrip(Json.stringify(Json.toJson(req)))

  def mapOutcome[O](
      p: BridgeOutcomePayload,
      onRejected: String => O,
      onTransitioned: (String, String) => O,
      onSucceededEmpty: O,
      onOther: String => O
  ): O = p.kind match {
    case "Rejected" =>
      onRejected(
        p.code.getOrElse(throw new IllegalStateException("Bridge Rejected outcome missing code"))
      )
    case "Transitioned" =>
      onTransitioned(
        p.target.getOrElse(throw new IllegalStateException("Bridge Transitioned outcome missing target")),
        p.value.getOrElse(throw new IllegalStateException("Bridge Transitioned outcome missing value"))
      )
    case "SucceededEmpty" => onSucceededEmpty
    case other => onOther(other)
  }
}

final class MonitorUiSwitchModeDriverSpec extends MonitorUiSwitchModeEarsContractSpec {
  import MonitorUiNodeBridge._
  import MonitorUiSwitchModeEarsContract._

  private def toSnapshot(p: FullBridgeStatePayload): StateSnapshot = StateSnapshot(
    authzMode = p.authzMode,
    availableUnits = p.availableUnits,
    busyUnits = p.busyUnits,
    connectionState = p.connectionState,
    controlChannelEnabled = p.controlChannelEnabled,
    conwipActiveWipItems = p.conwipActiveWipItems,
    dataSourceMode = p.dataSourceMode,
    inFlightItems = p.inFlightItems,
    liveBadgeVisible = p.liveBadgeVisible,
    pendingBreakpointItems = p.pendingBreakpointItems,
    replayBadgeVisible = p.replayBadgeVisible,
    replaySeq = p.replaySeq,
    totalUnits = p.totalUnits,
    uncertainHeldItems = p.uncertainHeldItems
  )

  override protected def driveSwitchMode(w: Witness): ExecutionResult = {
    val s = w.state
    val resp = call(
      SwitchModeBridgeReq(
        slice = "SwitchMode",
        state = RequestStatePayload(
          authzMode = s.authzMode,
          availableUnits = s.availableUnits,
          bandwidthEncoding = None,
          busyUnits = s.busyUnits,
          connectionState = s.connectionState,
          conservationDeltaAmountMinor = None,
          conservationDeltaItems = None,
          conservationRedAlert = None,
          controlChannelEnabled = s.controlChannelEnabled,
          conwipActiveWipItems = s.conwipActiveWipItems,
          dataSourceMode = s.dataSourceMode,
          escalationAlertLevel = None,
          inFlightItems = s.inFlightItems,
          liveBadgeVisible = s.liveBadgeVisible,
          pendingBreakpointItems = s.pendingBreakpointItems,
          replayBadgeVisible = s.replayBadgeVisible,
          replaySeq = s.replaySeq,
          timelineAxisMode = None,
          totalUnits = s.totalUnits,
          uncertainHeldItems = s.uncertainHeldItems
        ),
        modeAction = w.modeAction,
        targetReplaySeq = w.targetReplaySeq,
        controlTokenValid = w.controlTokenValid,
        controlTokenRoleMatches = w.controlTokenRoleMatches
      )
    )
    val outcome =
      mapOutcome(resp.outcome, Outcome.Rejected, Outcome.Transitioned, Outcome.SucceededEmpty, Outcome.Other)
    ExecutionResult(toSnapshot(resp.before), outcome, toSnapshot(resp.after))
  }
}

final class MonitorUiApplyProjectionPatchDriverSpec extends MonitorUiApplyProjectionPatchEarsContractSpec {
  import MonitorUiApplyProjectionPatchEarsContract._
  import MonitorUiNodeBridge._

  private def toSnapshot(p: FullBridgeStatePayload): StateSnapshot = StateSnapshot(
    authzMode = p.authzMode,
    availableUnits = p.availableUnits,
    busyUnits = p.busyUnits,
    connectionState = p.connectionState,
    conservationDeltaAmountMinor = p.conservationDeltaAmountMinor,
    conservationDeltaItems = p.conservationDeltaItems,
    conservationRedAlert = p.conservationRedAlert,
    controlChannelEnabled = p.controlChannelEnabled,
    conwipActiveWipItems = p.conwipActiveWipItems,
    dataSourceMode = p.dataSourceMode,
    escalationAlertLevel = p.escalationAlertLevel,
    inFlightItems = p.inFlightItems,
    liveBadgeVisible = p.liveBadgeVisible,
    pendingBreakpointItems = p.pendingBreakpointItems,
    replayBadgeVisible = p.replayBadgeVisible,
    replaySeq = p.replaySeq,
    totalUnits = p.totalUnits,
    uncertainHeldItems = p.uncertainHeldItems
  )

  override protected def driveApplyProjectionPatch(w: Witness): ExecutionResult = {
    val s = w.state
    val resp = call(
      ApplyPatchBridgeReq(
        slice = "ApplyProjectionPatch",
        state = RequestStatePayload(
          authzMode = s.authzMode,
          availableUnits = s.availableUnits,
          bandwidthEncoding = None,
          busyUnits = s.busyUnits,
          connectionState = s.connectionState,
          conservationDeltaAmountMinor = Some(s.conservationDeltaAmountMinor),
          conservationDeltaItems = Some(s.conservationDeltaItems),
          conservationRedAlert = Some(s.conservationRedAlert),
          controlChannelEnabled = s.controlChannelEnabled,
          conwipActiveWipItems = s.conwipActiveWipItems,
          dataSourceMode = s.dataSourceMode,
          escalationAlertLevel = Some(s.escalationAlertLevel),
          inFlightItems = s.inFlightItems,
          liveBadgeVisible = s.liveBadgeVisible,
          pendingBreakpointItems = s.pendingBreakpointItems,
          replayBadgeVisible = s.replayBadgeVisible,
          replaySeq = s.replaySeq,
          timelineAxisMode = None,
          totalUnits = s.totalUnits,
          uncertainHeldItems = s.uncertainHeldItems
        ),
        patchConnection = w.patchConnection,
        patchSourceMatchesMode = w.patchSourceMatchesMode,
        zeroItemBatchPresent = w.zeroItemBatchPresent,
        historyTimestampSynthesized = w.historyTimestampSynthesized,
        autoReleaseAttempted = w.autoReleaseAttempted,
        patchDeltaItems = w.patchDeltaItems,
        patchDeltaAmountMinor = w.patchDeltaAmountMinor,
        patchInFlightItems = w.patchInFlightItems,
        patchUncertainHeldItems = w.patchUncertainHeldItems,
        patchPendingBreakpointItems = w.patchPendingBreakpointItems,
        patchActiveWipItems = w.patchActiveWipItems,
        patchTotalUnits = w.patchTotalUnits,
        patchAvailableUnits = w.patchAvailableUnits,
        patchBusyUnits = w.patchBusyUnits,
        patchEscalationLevel = w.patchEscalationLevel
      )
    )
    val outcome =
      mapOutcome(resp.outcome, Outcome.Rejected, Outcome.Transitioned, Outcome.SucceededEmpty, Outcome.Other)
    ExecutionResult(toSnapshot(resp.before), outcome, toSnapshot(resp.after))
  }
}

final class MonitorUiSubmitControlActionDriverSpec extends MonitorUiSubmitControlActionEarsContractSpec {
  import MonitorUiNodeBridge._
  import MonitorUiSubmitControlActionEarsContract._

  private def toSnapshot(p: FullBridgeStatePayload): StateSnapshot = StateSnapshot(
    authzMode = p.authzMode,
    availableUnits = p.availableUnits,
    busyUnits = p.busyUnits,
    connectionState = p.connectionState,
    controlChannelEnabled = p.controlChannelEnabled,
    conwipActiveWipItems = p.conwipActiveWipItems,
    dataSourceMode = p.dataSourceMode,
    inFlightItems = p.inFlightItems,
    liveBadgeVisible = p.liveBadgeVisible,
    pendingBreakpointItems = p.pendingBreakpointItems,
    replayBadgeVisible = p.replayBadgeVisible,
    replaySeq = p.replaySeq,
    totalUnits = p.totalUnits,
    uncertainHeldItems = p.uncertainHeldItems
  )

  override protected def driveSubmitControlAction(w: Witness): ExecutionResult = {
    val s = w.state
    val resp = call(
      SubmitControlBridgeReq(
        slice = "SubmitControlAction",
        state = RequestStatePayload(
          authzMode = s.authzMode,
          availableUnits = s.availableUnits,
          bandwidthEncoding = None,
          busyUnits = s.busyUnits,
          connectionState = s.connectionState,
          conservationDeltaAmountMinor = None,
          conservationDeltaItems = None,
          conservationRedAlert = None,
          controlChannelEnabled = s.controlChannelEnabled,
          conwipActiveWipItems = s.conwipActiveWipItems,
          dataSourceMode = s.dataSourceMode,
          escalationAlertLevel = None,
          inFlightItems = s.inFlightItems,
          liveBadgeVisible = s.liveBadgeVisible,
          pendingBreakpointItems = s.pendingBreakpointItems,
          replayBadgeVisible = s.replayBadgeVisible,
          replaySeq = s.replaySeq,
          timelineAxisMode = None,
          totalUnits = s.totalUnits,
          uncertainHeldItems = s.uncertainHeldItems
        ),
        actionKind = w.actionKind,
        operatorPresent = w.operatorPresent,
        reasonPresent = w.reasonPresent,
        targetEntryExists = w.targetEntryExists,
        identityMatches = w.identityMatches,
        storedHoldIsBreakpoint = w.storedHoldIsBreakpoint
      )
    )
    val outcome =
      mapOutcome(resp.outcome, Outcome.Rejected, Outcome.Transitioned, Outcome.SucceededEmpty, Outcome.Other)
    ExecutionResult(toSnapshot(resp.before), outcome, toSnapshot(resp.after))
  }
}

final class MonitorUiConfigureSplitMergeDrawerDriverSpec extends MonitorUiConfigureSplitMergeDrawerEarsContractSpec {
  import MonitorUiConfigureSplitMergeDrawerEarsContract._
  import MonitorUiNodeBridge._

  private def toSnapshot(p: FullBridgeStatePayload): StateSnapshot = StateSnapshot(
    authzMode = p.authzMode,
    availableUnits = p.availableUnits,
    bandwidthEncoding = p.bandwidthEncoding,
    busyUnits = p.busyUnits,
    connectionState = p.connectionState,
    controlChannelEnabled = p.controlChannelEnabled,
    conwipActiveWipItems = p.conwipActiveWipItems,
    dataSourceMode = p.dataSourceMode,
    inFlightItems = p.inFlightItems,
    liveBadgeVisible = p.liveBadgeVisible,
    pendingBreakpointItems = p.pendingBreakpointItems,
    replayBadgeVisible = p.replayBadgeVisible,
    replaySeq = p.replaySeq,
    timelineAxisMode = p.timelineAxisMode,
    totalUnits = p.totalUnits,
    uncertainHeldItems = p.uncertainHeldItems
  )

  override protected def driveConfigureSplitMergeDrawer(w: Witness): ExecutionResult = {
    val s = w.state
    val resp = call(
      ConfigureSplitMergeBridgeReq(
        slice = "ConfigureSplitMergeDrawer",
        state = RequestStatePayload(
          authzMode = s.authzMode,
          availableUnits = s.availableUnits,
          bandwidthEncoding = Some(s.bandwidthEncoding),
          busyUnits = s.busyUnits,
          connectionState = s.connectionState,
          conservationDeltaAmountMinor = None,
          conservationDeltaItems = None,
          conservationRedAlert = None,
          controlChannelEnabled = s.controlChannelEnabled,
          conwipActiveWipItems = s.conwipActiveWipItems,
          dataSourceMode = s.dataSourceMode,
          escalationAlertLevel = None,
          inFlightItems = s.inFlightItems,
          liveBadgeVisible = s.liveBadgeVisible,
          pendingBreakpointItems = s.pendingBreakpointItems,
          replayBadgeVisible = s.replayBadgeVisible,
          replaySeq = s.replaySeq,
          timelineAxisMode = Some(s.timelineAxisMode),
          totalUnits = s.totalUnits,
          uncertainHeldItems = s.uncertainHeldItems
        ),
        targetAxis = w.targetAxis,
        targetEncoding = w.targetEncoding,
        dualEncodingRequested = w.dualEncodingRequested,
        crossWoMergeEdgeRequested = w.crossWoMergeEdgeRequested,
        targetEntryExists = w.targetEntryExists,
        lotIdMatches = w.lotIdMatches,
        branchCount = w.branchCount
      )
    )
    val outcome =
      mapOutcome(resp.outcome, Outcome.Rejected, Outcome.Transitioned, Outcome.SucceededEmpty, Outcome.Other)
    ExecutionResult(toSnapshot(resp.before), outcome, toSnapshot(resp.after))
  }
}

final class MonitorUiSubmitEquipmentControlActionDriverSpec
    extends MonitorUiSubmitEquipmentControlActionEarsContractSpec {
  import MonitorUiNodeBridge._
  import MonitorUiSubmitEquipmentControlActionEarsContract._

  private def toSnapshot(p: FullBridgeStatePayload): StateSnapshot = StateSnapshot(
    authzMode = p.authzMode,
    availableUnits = p.availableUnits,
    busyUnits = p.busyUnits,
    connectionState = p.connectionState,
    controlChannelEnabled = p.controlChannelEnabled,
    conwipActiveWipItems = p.conwipActiveWipItems,
    dataSourceMode = p.dataSourceMode,
    inFlightItems = p.inFlightItems,
    liveBadgeVisible = p.liveBadgeVisible,
    pendingBreakpointItems = p.pendingBreakpointItems,
    replayBadgeVisible = p.replayBadgeVisible,
    replaySeq = p.replaySeq,
    totalUnits = p.totalUnits,
    uncertainHeldItems = p.uncertainHeldItems
  )

  override protected def driveSubmitEquipmentControlAction(w: Witness): ExecutionResult = {
    val s = w.state
    val resp = call(
      SubmitEquipmentControlBridgeReq(
        slice = "SubmitEquipmentControlAction",
        state = RequestStatePayload(
          authzMode = s.authzMode,
          availableUnits = s.availableUnits,
          bandwidthEncoding = None,
          busyUnits = s.busyUnits,
          connectionState = s.connectionState,
          conservationDeltaAmountMinor = None,
          conservationDeltaItems = None,
          conservationRedAlert = None,
          controlChannelEnabled = s.controlChannelEnabled,
          conwipActiveWipItems = s.conwipActiveWipItems,
          dataSourceMode = s.dataSourceMode,
          escalationAlertLevel = None,
          inFlightItems = s.inFlightItems,
          liveBadgeVisible = s.liveBadgeVisible,
          pendingBreakpointItems = s.pendingBreakpointItems,
          replayBadgeVisible = s.replayBadgeVisible,
          replaySeq = s.replaySeq,
          timelineAxisMode = None,
          totalUnits = s.totalUnits,
          uncertainHeldItems = s.uncertainHeldItems
        ),
        equipActionKind = w.equipActionKind,
        operatorPresent = w.operatorPresent,
        reasonPresent = w.reasonPresent,
        targetEntryExists = w.targetEntryExists,
        identityMatches = w.identityMatches,
        capabilitySupported = w.capabilitySupported,
        equipmentStateEligible = w.equipmentStateEligible,
        verificationResolutionValid = w.verificationResolutionValid
      )
    )
    val outcome =
      mapOutcome(resp.outcome, Outcome.Rejected, Outcome.Transitioned, Outcome.SucceededEmpty, Outcome.Other)
    ExecutionResult(toSnapshot(resp.before), outcome, toSnapshot(resp.after))
  }
}

final class MonitorUiRenderSpatialCustodyDriverSpec extends MonitorUiRenderSpatialCustodyEarsContractSpec {
  import MonitorUiNodeBridge._
  import MonitorUiRenderSpatialCustodyEarsContract._

  private def toSnapshot(p: FullBridgeStatePayload): StateSnapshot = StateSnapshot(
    authzMode = p.authzMode,
    availableUnits = p.availableUnits,
    busyUnits = p.busyUnits,
    connectionState = p.connectionState,
    controlChannelEnabled = p.controlChannelEnabled,
    conwipActiveWipItems = p.conwipActiveWipItems,
    dataSourceMode = p.dataSourceMode,
    escalationAlertLevel = p.escalationAlertLevel,
    inFlightItems = p.inFlightItems,
    liveBadgeVisible = p.liveBadgeVisible,
    pendingBreakpointItems = p.pendingBreakpointItems,
    replayBadgeVisible = p.replayBadgeVisible,
    replaySeq = p.replaySeq,
    totalUnits = p.totalUnits,
    uncertainHeldItems = p.uncertainHeldItems
  )

  override protected def driveRenderSpatialCustody(w: Witness): ExecutionResult = {
    val s = w.state
    val resp = call(
      RenderSpatialCustodyBridgeReq(
        slice = "RenderSpatialCustody",
        state = RequestStatePayload(
          authzMode = s.authzMode,
          availableUnits = s.availableUnits,
          bandwidthEncoding = None,
          busyUnits = s.busyUnits,
          connectionState = s.connectionState,
          conservationDeltaAmountMinor = None,
          conservationDeltaItems = None,
          conservationRedAlert = None,
          controlChannelEnabled = s.controlChannelEnabled,
          conwipActiveWipItems = s.conwipActiveWipItems,
          dataSourceMode = s.dataSourceMode,
          escalationAlertLevel = Some(s.escalationAlertLevel),
          inFlightItems = s.inFlightItems,
          liveBadgeVisible = s.liveBadgeVisible,
          pendingBreakpointItems = s.pendingBreakpointItems,
          replayBadgeVisible = s.replayBadgeVisible,
          replaySeq = s.replaySeq,
          timelineAxisMode = None,
          totalUnits = s.totalUnits,
          uncertainHeldItems = s.uncertainHeldItems
        ),
        patchSourceMatchesMode = w.patchSourceMatchesMode,
        spatialViolationActive = w.spatialViolationActive,
        spatialEquipmentQueuedItems = w.spatialEquipmentQueuedItems,
        spatialEquipmentActiveItems = w.spatialEquipmentActiveItems,
        spatialCustodyPoolItems = w.spatialCustodyPoolItems,
        spatialInTransitItems = w.spatialInTransitItems,
        poolMaxBatchSlots = w.poolMaxBatchSlots,
        poolMaxTotalItems = w.poolMaxTotalItems,
        poolOccupiedSlots = w.poolOccupiedSlots,
        poolReservedSlots = w.poolReservedSlots,
        poolOccupiedItems = w.poolOccupiedItems,
        poolReservedItems = w.poolReservedItems,
        routeInFlightBadgeItems = w.routeInFlightBadgeItems,
        activeInFlightNodeItems = w.activeInFlightNodeItems,
        busyUnitContextComplete = w.busyUnitContextComplete,
        busyUnitActiveItemCount = w.busyUnitActiveItemCount,
        highlightLotRequested = w.highlightLotRequested,
        highlightLotExists = w.highlightLotExists
      )
    )
    val outcome =
      mapOutcome(resp.outcome, Outcome.Rejected, Outcome.Transitioned, Outcome.SucceededEmpty, Outcome.Other)
    ExecutionResult(toSnapshot(resp.before), outcome, toSnapshot(resp.after))
  }
}

/** Umbrella suite running all 6 locked `MonitorUi` EARS Contract TCKs against the real TypeScript state machine. */
final class MonitorUiContractTckDriversSpec
    extends Suites(
      new MonitorUiSwitchModeDriverSpec,
      new MonitorUiApplyProjectionPatchDriverSpec,
      new MonitorUiSubmitControlActionDriverSpec,
      new MonitorUiSubmitEquipmentControlActionDriverSpec,
      new MonitorUiConfigureSplitMergeDrawerDriverSpec,
      new MonitorUiRenderSpatialCustodyDriverSpec
    )

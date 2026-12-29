package net.imadz.monarch.persistence.equipment

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.SnapshotMeta
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit, SnapshotTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.{CustodyLocationRef, CustodyReservationId}
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import org.scalatest.BeforeAndAfterAll

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration._
import scala.concurrent.{Future, Promise}

/** Shared live-actor harness driving all 7 locked Wave 2b3 EquipmentHost & EquipmentManager Contract TCKs against real
  * event-sourced Akka Persistence actors (zero mocks, zero weak assertions).
  */
private[equipment] object EquipmentWave2b3TckHarness {

  private val TestConfig =
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.parseResources("equipment-reference.conf"))

  val BaseTime: Instant = Instant.parse("2026-12-27T12:00:00Z")
  val WoId: WorkOrderId = WorkOrderId("wo-tck-2b3")
  val WrongWoId: WorkOrderId = WorkOrderId("wo-wrong-2b3")
  val LotIdVal: LotId = LotId("lot-tck-2b3")
  val WrongLotId: LotId = LotId("lot-wrong-2b3")
  val OrigLotId: OriginalLotId = OriginalLotId("orig-tck-2b3")
  val AreaIdVal: AreaId = AreaId("area-tck-2b3")
  val WrongAreaId: AreaId = AreaId("area-wrong-2b3")
  val NodeIdVal: NodeId = NodeId("node-tck-2b3")
  val CodecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => throw new IllegalStateException(e.toString), identity)

  private val keyPair =
    JcaAsymmetricProof
      .generateEcdsaP256("cp-tck-2b3", "k1")
      .fold(e => throw new IllegalStateException(e.toString), kp => kp)
  val Signer: TokenProofSigner = keyPair._1
  val PubEntry = keyPair._2
  val BadSigner: TokenProofSigner =
    JcaAsymmetricProof
      .generateEcdsaP256("cp-bad-2b3", "k-bad")
      .fold(e => throw new IllegalStateException(e.toString), _._1)
  val Verifier: KeyRingProofVerifier = new KeyRingProofVerifier("cp-tck-2b3", Vector(PubEntry))

  def newTestKit(name: String): ActorTestKit = ActorTestKit(name, TestConfig)

  def normalizeRejectCode(raw: String): String = {
    val idx = raw.indexOf(':')
    if (idx > 0) raw.substring(0, idx) else raw
  }

  final class ToggleDecodeCodec(val failDecode: AtomicBoolean) extends BoundedPayloadCodec[String](CodecSettings) {
    override val codecTypeId: String = "host.tck.input"
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1

    override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] =
      Right(value.getBytes(UTF_8))

    override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
      if (failDecode.get()) Left(CoreRejectCodes.harmless(CoreRejectCodes.PayloadDecodeFailed))
      else Right(new String(bytes, UTF_8))
  }

  final class PlainFeedbackCodec extends BoundedPayloadCodec[String](CodecSettings) {
    override val codecTypeId: String = "host.tck.feedback"
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1

    override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] =
      Right(value.getBytes(UTF_8))

    override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
      Right(new String(bytes, UTF_8))
  }

  final class ControllableHostBehavior(
      override val capabilities: Set[LifecycleCommandKind],
      holdKind: LifecycleCommandKind
  ) extends EquipmentBehavior[String, String] {

    val heldCommandInvoked: Promise[Unit] = Promise[Unit]()
    private val neverComplete = Promise[Either[RejectCode, Unit]]()
    private val neverStart = Promise[Either[RejectCode, Option[ExternalTicketRef]]]()

    override def prepare(input: String): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))

    override def start(input: String, report: Report): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      if (holdKind == LifecycleCommandKind.Start) {
        heldCommandInvoked.trySuccess(())
        neverStart.future
      } else {
        Future.successful(Right(Some(ExternalTicketRef("ext-tck-1"))))
      }

    override def pause(): Future[Either[RejectCode, Unit]] =
      if (holdKind == LifecycleCommandKind.Pause) {
        heldCommandInvoked.trySuccess(())
        neverComplete.future
      } else {
        Future.successful(Right(()))
      }

    override def resume(): Future[Either[RejectCode, Unit]] =
      if (holdKind == LifecycleCommandKind.Resume) {
        heldCommandInvoked.trySuccess(())
        neverComplete.future
      } else {
        Future.successful(Right(()))
      }

    override def gracefulStop(): Future[Either[RejectCode, Unit]] =
      if (holdKind == LifecycleCommandKind.GracefulStop) {
        heldCommandInvoked.trySuccess(())
        neverComplete.future
      } else {
        Future.successful(Right(()))
      }

    override def abort(): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))

    override def onPassivate(): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))

    override def onRecoveryCompleted(ctx: RecoveryContext[String]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  def hostSettings: EquipmentHostSettings =
    hostSettingsWithCustody(requireCustodyReservation = true)

  def hostSettingsWithCustody(requireCustodyReservation: Boolean): EquipmentHostSettings =
    EquipmentHostSettings
      .create(
        payloadCodecSettings = CodecSettings,
        heartbeatTimeout = 60.seconds,
        feedbackAckRetryInterval = 60.seconds,
        passivateRetryBackoff = 100.millis,
        passivateMaxRetries = 1,
        transitionTimeout = None,
        snapshotEvery = 50,
        keepNSnapshots = 2,
        requireCustodyReservation = requireCustodyReservation
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)

  def buildTokenForHost(
      isAreaOpsScope: Boolean,
      tokenWorkOrderMatches: Boolean,
      tokenLotMatches: Boolean,
      tokenAreaMatches: Boolean,
      opsActionAllowed: Boolean,
      opsTtlCompliant: Boolean,
      tokenProofValid: Boolean,
      tokenNotExpired: Boolean,
      tokenGen: Long,
      kind: LifecycleCommandKind
  ): FencingToken = {
    val targetArea = if (tokenAreaMatches) AreaIdVal else WrongAreaId
    val scope: TokenScope =
      if (isAreaOpsScope) {
        val allowed: Set[LifecycleCommandKind] =
          if (opsActionAllowed && !kind.isAdvance) Set(kind)
          else if (kind == LifecycleCommandKind.Pause) Set(LifecycleCommandKind.Abort)
          else Set(LifecycleCommandKind.Pause)
        AreaOpsTokenScope
          .create(targetArea, "tck-ops", allowed, 60.seconds)
          .fold(e => throw new IllegalStateException(e.toString), identity)
      } else {
        val wo = if (tokenWorkOrderMatches) WoId else WrongWoId
        val lot = if (tokenLotMatches) LotIdVal else WrongLotId
        LotTokenScope(wo, lot, Some(targetArea))
      }
    val expiresAt =
      if (!tokenNotExpired) BaseTime.minusSeconds(5L)
      else if (isAreaOpsScope && !opsTtlCompliant) BaseTime.plusSeconds(120L)
      else BaseTime.plusSeconds(30L)
    val gens = TokenGenerations(system = tokenGen, workOrder = tokenGen, lot = tokenGen, area = tokenGen)
    val draft = FencingToken(scope, gens, expiresAt, IssuerProof("cp-tck-2b3", "k1", "ECDSA", ""))
    val sgn = if (tokenProofValid) Signer else BadSigner
    val proof = sgn
      .sign(CanonicalProofPayload.forToken(draft))
      .fold(e => throw new IllegalStateException(e.toString), p => p)
    draft.copy(proof = proof)
  }

  def persistedEventNames(testKit: ActorTestKit, persistenceId: String): Vector[String] =
    PersistenceTestKit(testKit.system).persistedInStorage(persistenceId).toVector.map(_.getClass.getSimpleName)

  def spawnAndDriveHostToState(
      testKit: ActorTestKit,
      targetExecState: String,
      targetAuthGen: Long,
      targetTransitionEpoch: Long,
      capabilitySupported: Boolean,
      commandKind: LifecycleCommandKind,
      failDecodeFlag: AtomicBoolean
  ): (ActorRef[EquipmentHostCommand[String, String]], ControllableHostBehavior, String) = {
    val eqId = EquipmentId(s"eq-tck-${UUID.randomUUID().toString.take(8)}")
    val caps: Set[LifecycleCommandKind] =
      if (capabilitySupported) LifecycleCommandKind.all
      else LifecycleCommandKind.all - commandKind
    val setupCaps: Set[LifecycleCommandKind] =
      if (targetExecState == "Idle") caps
      else caps + LifecycleCommandKind.Prepare + LifecycleCommandKind.Start + LifecycleCommandKind.Pause
    val behavior = new ControllableHostBehavior(
      capabilities = if (capabilitySupported) LifecycleCommandKind.all else setupCaps - commandKind,
      holdKind = commandKind
    )
    // When testing capabilitySupported = false for Start/Pause/Resume/GracefulStop:
    //   - Start with Ready needs Prepare (not Start)
    //   - Pause with Running needs Prepare+Start (not Pause)
    //   - Resume with Paused needs Prepare+Start+Pause (not Resume)
    //   - GracefulStop with Running/Paused needs Prepare+Start(+Pause) (not GracefulStop)
    // In every case `LifecycleCommandKind.all - commandKind` has all prerequisite capabilities!
    val host = testKit.spawn(
      EquipmentHost[String, String](
        equipmentId = eqId,
        areaId = AreaIdVal,
        behavior = behavior,
        inputCodec = new ToggleDecodeCodec(failDecodeFlag),
        rawFeedbackCodec = new PlainFeedbackCodec(),
        proofVerifier = Verifier,
        settings = hostSettings,
        clock = () => BaseTime
      )
    )
    if (targetAuthGen > 1L) {
      val genCmd = ControlPlaneLedger()
        .initiateRotation(RotationScope.SystemScope, Set(AreaIdVal), Signer, BaseTime, jumpTo = Some(targetAuthGen))
        .fold(e => throw new IllegalStateException(e.toString), _.command)
      val ackProbe = testKit.createTestProbe[Either[RejectCode, GenerationUpdateAck]]()
      host ! ApplyGenerationUpdate(genCmd, ackProbe.ref)
      ackProbe.receiveMessage()
    }
    val setupToken = buildTokenForHost(
      isAreaOpsScope = false,
      tokenWorkOrderMatches = true,
      tokenLotMatches = true,
      tokenAreaMatches = true,
      opsActionAllowed = true,
      opsTtlCompliant = true,
      tokenProofValid = true,
      tokenNotExpired = true,
      tokenGen = targetAuthGen,
      kind = LifecycleCommandKind.Prepare
    )
    val replyProbe = testKit.createTestProbe[HostCommandReply]()
    if (targetExecState == "Ready" || targetExecState == "Running" || targetExecState == "Paused") {
      host ! PrepareCommand(
        WoId,
        LotIdVal,
        ProcessBatchId("pb-tck-1"),
        NodeIdVal,
        EquipmentAreaBatchId("eab-tck-1"),
        "in-1",
        setupToken,
        replyProbe.ref
      )
      replyProbe.receiveMessage()
    }
    if (targetExecState == "Running" || targetExecState == "Paused") {
      host ! StartCommand(setupToken, replyProbe.ref)
      replyProbe.receiveMessage()
    }
    if (targetExecState == "Paused") {
      host ! PauseCommand(setupToken, replyProbe.ref)
      replyProbe.receiveMessage()
    }
    val snapProbe = testKit.createTestProbe[EquipmentHostView]()
    host ! GetHostSnapshot(snapProbe.ref)
    val current = snapProbe.receiveMessage()
    require(
      current.transitionEpoch == targetTransitionEpoch,
      s"Host setup transitionEpoch=${current.transitionEpoch} != expected=$targetTransitionEpoch for state=$targetExecState"
    )
    (host, behavior, EquipmentHost.persistenceIdFor(AreaIdVal, eqId))
  }

  def hostSnapshot(testKit: ActorTestKit, host: ActorRef[EquipmentHostCommand[String, String]]): EquipmentHostView = {
    val p = testKit.createTestProbe[EquipmentHostView]()
    host ! GetHostSnapshot(p.ref)
    p.receiveMessage()
  }

  def runHostLifecycleCommand(
      testKit: ActorTestKit,
      host: ActorRef[EquipmentHostCommand[String, String]],
      behavior: ControllableHostBehavior,
      cmdBuilder: ActorRef[HostCommandReply] => EquipmentHostCommand[String, String]
  ): Either[String, Unit] = {
    val replyProbe = testKit.createTestProbe[HostCommandReply]()
    host ! cmdBuilder(replyProbe.ref)
    val deadline = System.nanoTime() + 3.seconds.toNanos
    while (!behavior.heldCommandInvoked.isCompleted && System.nanoTime() < deadline) {
      try {
        val reply = replyProbe.receiveMessage(50.millis)
        reply match {
          case HostCommandReply.Rejected(code, _) => return Left(normalizeRejectCode(code.businessCode))
          case _ => return Right(())
        }
      } catch {
        case _: AssertionError => ()
      }
    }
    if (behavior.heldCommandInvoked.isCompleted) Right(())
    else {
      val reply = replyProbe.receiveMessage(1.second)
      reply match {
        case HostCommandReply.Rejected(code, _) => Left(normalizeRejectCode(code.businessCode))
        case _ => Right(())
      }
    }
  }

  def makeManagerSettings(
      maxItems: Long,
      maxBytes: Long,
      maxBatchItems: Long,
      maxConcurrentBatches: Long
  ): EquipmentManagerSettings = {
    val cap = Capacity
      .create(maxItems, maxBytes, maxBatchItems, maxConcurrentBatches.toInt)
      .fold(e => throw new IllegalStateException(e.toString), identity)
    EquipmentManagerSettings
      .create(
        capacity = cap,
        groupingPolicy = GroupingPolicy.WithinWorkOrder(),
        maxInAreaRedispatches = 0,
        hostGenAckTimeout = 30.seconds,
        hostGenRetryInterval = 30.seconds,
        snapshotEvery = 50,
        keepNSnapshots = 2
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)
  }

  def makeReg(
      areaId: AreaId,
      pbId: String,
      itemCount: Long,
      byteSize: Long
  ): AreaBatchRegistration[WholeBatchInput[String]] = {
    val pid = ProcessBatchId(pbId)
    val manifest = BatchManifest(pid, OrigLotId, LotIdVal, math.max(1L, itemCount), 100L, Vector.empty)
    val input = WholeBatchInput(s"payload-$pbId", manifest)
    val pb = ProcessBatch[WholeBatchInput[String], String](pid, WoId, OrigLotId, LotIdVal, areaId, input)
    AreaBatchRegistration(pb, byteSize, GroupKey("grp-tck"))
  }

  final case class ManagerSetupContext(
      areaId: AreaId,
      manager: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]],
      existingPbId: Option[String]
  )

  def setupManagerForState(
      testKit: ActorTestKit,
      admissionMode: String,
      maintenanceMode: String,
      authGen: Long,
      genSyncPhase: String,
      fanoutHookActive: Boolean,
      pendingHostAcks: Long,
      maxItems: Long,
      maxBytes: Long,
      maxBatchItems: Long,
      maxConcurrentBatches: Long,
      queuedCount: Long,
      inFlightCount: Long,
      heldVerificationCount: Long,
      usedItems: Long,
      usedBytes: Long,
      gate1PassFlag: AtomicBoolean
  ): ManagerSetupContext = {
    val areaId = AreaId(s"area-tck-${UUID.randomUUID().toString.take(8)}")
    val settings = makeManagerSettings(maxItems, maxBytes, maxBatchItems, maxConcurrentBatches)
    val validator: PreAdmissionValidator[WholeBatchInput[String]] =
      (_: WholeBatchInput[String], _: AreaId, _: EquipmentId) =>
        if (gate1PassFlag.get()) Right(())
        else Left(CoreRejectCodes.harmless(CoreRejectCodes.PreAdmissionRejected))
    val silentHosts: Map[EquipmentId, ActorRef[EquipmentHostCommand[WholeBatchInput[String], String]]] =
      (1L to pendingHostAcks).map { i =>
        val eq = EquipmentId(s"eq-fanout-$i")
        eq -> testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]().ref
      }.toMap

    val spawnMgr = (autoArm: Boolean, initExcluded: Boolean) =>
      testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaId,
          settings = settings,
          proofVerifier = Verifier,
          preAdmissionValidator = Some(validator),
          initialExcludedAwaitingSync = initExcluded,
          clock = () => BaseTime,
          initialActiveHosts = silentHosts,
          autoArmOnRecovery = autoArm
        )
      )

    var mgr = spawnMgr(true, false)
    val totalBatches = queuedCount + inFlightCount
    var firstPb: Option[String] = None
    if (totalBatches > 0L) {
      val baseItems = usedItems - (totalBatches - 1L)
      val baseBytes = usedBytes - (totalBatches - 1L)
      val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val pullProbe = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      val pfProbe = testKit.createTestProbe[Either[RejectCode, PrepareFailureAction]]()
      var heldRem = heldVerificationCount
      var idx = 0L
      while (idx < inFlightCount) {
        val pbName = s"pb-inf-$idx"
        if (firstPb.isEmpty) firstPb = Some(pbName)
        val it = if (idx == 0L) math.min(maxBatchItems, baseItems) else 1L
        val by = if (idx == 0L) baseBytes else 1L
        mgr ! RegisterBatchCommand(makeReg(areaId, pbName, it, by), EquipmentId("eq-1"), regProbe.ref)
        regProbe.receiveMessage()
        mgr ! PullBatchCommand(EquipmentId("eq-1"), grouped = false, customBuilder = None, pullProbe.ref)
        val pulled = pullProbe.receiveMessage().fold(e => throw new IllegalStateException(e.toString), identity)
        if (heldRem > 0L) {
          mgr ! AccountPrepareFailedCommand(
            pulled.equipmentAreaBatchId,
            CoreRejectCodes.dangerousKeepAlive("TCK_HOLD"),
            pfProbe.ref
          )
          pfProbe.receiveMessage()
          heldRem -= 1L
        }
        idx += 1L
      }
      var remainingItems =
        usedItems - (if (inFlightCount > 0L) math.min(maxBatchItems, baseItems) + (inFlightCount - 1L) else 0L)
      var remainingBytes = usedBytes - (if (inFlightCount > 0L) baseBytes + (inFlightCount - 1L) else 0L)
      var qIdx = 0L
      while (qIdx < queuedCount) {
        val pbName = s"pb-q-$qIdx"
        if (firstPb.isEmpty) firstPb = Some(pbName)
        val leftCount = queuedCount - qIdx
        val it = if (leftCount == 1L) remainingItems else 1L
        val by = if (leftCount == 1L) remainingBytes else 1L
        mgr ! RegisterBatchCommand(makeReg(areaId, pbName, it, by), EquipmentId("eq-1"), regProbe.ref)
        regProbe.receiveMessage()
        remainingItems -= it
        remainingBytes -= by
        qIdx += 1L
      }
    }

    if (maintenanceMode == AreaMaintenanceMode.DrainingName) {
      val p = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      mgr ! DrainAreaCommand("op-setup", ControlPlaneRole.ControlOperator, "tck-setup-drain", p.ref)
      p.receiveMessage()
    }

    if (genSyncPhase == "FanoutInProgress" && pendingHostAcks > 0L) {
      val targetGen = math.max(authGen, 1L)
      val genCmd =
        if (targetGen > 1L) {
          ControlPlaneLedger()
            .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), Signer, BaseTime, jumpTo = Some(targetGen))
            .fold(e => throw new IllegalStateException(e.toString), _.command)
        } else {
          // Use ExcludedAwaitingSync + gen=1 so needsSync=true triggers AreaGenerationSynced fanout at authGen=1!
          val exProbe = testKit.createTestProbe[EquipmentManagerView]()
          mgr ! MarkExcludedAwaitingSyncCommand(exProbe.ref)
          exProbe.receiveMessage()
          val raw = UpdateAuthoritativeGeneration(
            scope = RotationScope.AreaScope(areaId),
            newGeneration = 1L,
            proof = IssuerProof("cp-tck-2b3", "k1", "ECDSA", ""),
            issuedAt = BaseTime,
            proofExpiresAt = Some(BaseTime.plusSeconds(300L))
          )
          val sig = Signer
            .sign(CanonicalProofPayload.forGenerationUpdate(raw))
            .fold(e => throw new IllegalStateException(e.toString), p => p)
          raw.copy(proof = sig)
        }
      val ackProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgr ! SyncAreaGenerationCommand(genCmd, ackProbe.ref)
      // Wait for durable AreaGenerationSynced to enter pending fanout
      val snapP = testKit.createTestProbe[EquipmentManagerView]()
      var synced = false
      val deadline = System.nanoTime() + 3.seconds.toNanos
      while (!synced && System.nanoTime() < deadline) {
        mgr ! GetManagerSnapshot(snapP.ref)
        val v = snapP.receiveMessage()
        if (v.pendingFanoutHosts.size == pendingHostAcks.toInt) synced = true
      }
      if (!fanoutHookActive) {
        testKit.stop(mgr)
        mgr = spawnMgr(false, admissionMode == "ExcludedAwaitingSync")
      }
    } else if (authGen > 1L) {
      val genCmd = ControlPlaneLedger()
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), Signer, BaseTime, jumpTo = Some(authGen))
        .fold(e => throw new IllegalStateException(e.toString), _.command)
      val ackProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgr ! SyncAreaGenerationCommand(genCmd, ackProbe.ref)
      ackProbe.receiveMessage()
    }

    if (admissionMode == "ExcludedAwaitingSync") {
      val exProbe = testKit.createTestProbe[EquipmentManagerView]()
      mgr ! MarkExcludedAwaitingSyncCommand(exProbe.ref)
      exProbe.receiveMessage()
    }

    ManagerSetupContext(areaId, mgr, firstPb)
  }

  def managerSnapshot(
      testKit: ActorTestKit,
      mgr: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]]
  ): EquipmentManagerView = {
    val p = testKit.createTestProbe[EquipmentManagerView]()
    mgr ! GetManagerSnapshot(p.ref)
    p.receiveMessage()
  }
}

final class EquipmentHostStartTckDriverSpec extends EquipmentHostStartEarsContractSpec with BeforeAndAfterAll {
  import EquipmentHostStartEarsContract._
  import EquipmentWave2b3TckHarness._

  private val testKit = newTestKit("EquipmentHostStartTckDriverSpec")

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def snapOf(v: EquipmentHostView): StateSnapshot =
    StateSnapshot(
      authGen = v.authoritativeGenerations.system,
      execState = v.executionState.toString,
      inFlightHookActive = false,
      occupancy = v.occupancyPhase.toString,
      transitionEpoch = v.transitionEpoch
    )

  override protected def driveStart(w: Witness): ExecutionResult = {
    val failDecode = new AtomicBoolean(false)
    val (host, behavior, hostPid) = spawnAndDriveHostToState(
      testKit = testKit,
      targetExecState = w.state.execState,
      targetAuthGen = w.state.authGen,
      targetTransitionEpoch = w.state.transitionEpoch,
      capabilitySupported = w.capabilitySupported,
      commandKind = LifecycleCommandKind.Start,
      failDecodeFlag = failDecode
    )
    val before = snapOf(hostSnapshot(testKit, host))
    val eventsBefore = persistedEventNames(testKit, hostPid).size
    failDecode.set(!w.payloadDecoded)
    val token = buildTokenForHost(
      isAreaOpsScope = w.isAreaOpsScope,
      tokenWorkOrderMatches = w.tokenWorkOrderMatches,
      tokenLotMatches = w.tokenLotMatches,
      tokenAreaMatches = w.tokenAreaMatches,
      opsActionAllowed = true,
      opsTtlCompliant = true,
      tokenProofValid = w.tokenProofValid,
      tokenNotExpired = w.tokenNotExpired,
      tokenGen = w.tokenGen,
      kind = LifecycleCommandKind.Start
    )
    val outcome: Outcome = runHostLifecycleCommand(testKit, host, behavior, StartCommand(token, _)) match {
      case Left(code) => Outcome.Rejected(code)
      case Right(()) =>
        val delta = persistedEventNames(testKit, hostPid).drop(eventsBefore)
        delta match {
          case Vector() => Outcome.SucceededEmpty
          case Vector(single) => Outcome.Emitted(single)
          case many => throw new IllegalStateException(s"Expected 0 or 1 persisted event, got: $many")
        }
    }
    val after = snapOf(hostSnapshot(testKit, host))
    testKit.stop(host)
    ExecutionResult(before, outcome, after)
  }
}

final class EquipmentHostPauseTckDriverSpec extends EquipmentHostPauseEarsContractSpec with BeforeAndAfterAll {
  import EquipmentHostPauseEarsContract._
  import EquipmentWave2b3TckHarness._

  private val testKit = newTestKit("EquipmentHostPauseTckDriverSpec")

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def snapOf(v: EquipmentHostView): StateSnapshot =
    StateSnapshot(
      authGen = v.authoritativeGenerations.system,
      execState = v.executionState.toString,
      inFlightHookActive = false,
      occupancy = v.occupancyPhase.toString,
      transitionEpoch = v.transitionEpoch
    )

  override protected def drivePause(w: Witness): ExecutionResult = {
    val (host, behavior, hostPid) = spawnAndDriveHostToState(
      testKit = testKit,
      targetExecState = w.state.execState,
      targetAuthGen = w.state.authGen,
      targetTransitionEpoch = w.state.transitionEpoch,
      capabilitySupported = w.capabilitySupported,
      commandKind = LifecycleCommandKind.Pause,
      failDecodeFlag = new AtomicBoolean(false)
    )
    val before = snapOf(hostSnapshot(testKit, host))
    val eventsBefore = persistedEventNames(testKit, hostPid).size
    val token = buildTokenForHost(
      isAreaOpsScope = w.isAreaOpsScope,
      tokenWorkOrderMatches = w.tokenWorkOrderMatches,
      tokenLotMatches = w.tokenLotMatches,
      tokenAreaMatches = w.tokenAreaMatches,
      opsActionAllowed = w.opsActionAllowed,
      opsTtlCompliant = w.opsTtlCompliant,
      tokenProofValid = w.tokenProofValid,
      tokenNotExpired = w.tokenNotExpired,
      tokenGen = w.tokenGen,
      kind = LifecycleCommandKind.Pause
    )
    val outcome: Outcome = runHostLifecycleCommand(testKit, host, behavior, PauseCommand(token, _)) match {
      case Left(code) => Outcome.Rejected(code)
      case Right(()) =>
        val delta = persistedEventNames(testKit, hostPid).drop(eventsBefore)
        delta match {
          case Vector() => Outcome.SucceededEmpty
          case Vector(single) => Outcome.Emitted(single)
          case many => throw new IllegalStateException(s"Expected 0 or 1 persisted event, got: $many")
        }
    }
    val after = snapOf(hostSnapshot(testKit, host))
    testKit.stop(host)
    ExecutionResult(before, outcome, after)
  }
}

final class EquipmentHostResumeTckDriverSpec extends EquipmentHostResumeEarsContractSpec with BeforeAndAfterAll {
  import EquipmentHostResumeEarsContract._
  import EquipmentWave2b3TckHarness._

  private val testKit = newTestKit("EquipmentHostResumeTckDriverSpec")

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def snapOf(v: EquipmentHostView): StateSnapshot =
    StateSnapshot(
      authGen = v.authoritativeGenerations.system,
      execState = v.executionState.toString,
      inFlightHookActive = false,
      occupancy = v.occupancyPhase.toString,
      transitionEpoch = v.transitionEpoch
    )

  override protected def driveResume(w: Witness): ExecutionResult = {
    val (host, behavior, hostPid) = spawnAndDriveHostToState(
      testKit = testKit,
      targetExecState = w.state.execState,
      targetAuthGen = w.state.authGen,
      targetTransitionEpoch = w.state.transitionEpoch,
      capabilitySupported = w.capabilitySupported,
      commandKind = LifecycleCommandKind.Resume,
      failDecodeFlag = new AtomicBoolean(false)
    )
    val before = snapOf(hostSnapshot(testKit, host))
    val eventsBefore = persistedEventNames(testKit, hostPid).size
    val token = buildTokenForHost(
      isAreaOpsScope = w.isAreaOpsScope,
      tokenWorkOrderMatches = w.tokenWorkOrderMatches,
      tokenLotMatches = w.tokenLotMatches,
      tokenAreaMatches = w.tokenAreaMatches,
      opsActionAllowed = true,
      opsTtlCompliant = true,
      tokenProofValid = w.tokenProofValid,
      tokenNotExpired = w.tokenNotExpired,
      tokenGen = w.tokenGen,
      kind = LifecycleCommandKind.Resume
    )
    val outcome: Outcome = runHostLifecycleCommand(testKit, host, behavior, ResumeCommand(token, _)) match {
      case Left(code) => Outcome.Rejected(code)
      case Right(()) =>
        val delta = persistedEventNames(testKit, hostPid).drop(eventsBefore)
        delta match {
          case Vector() => Outcome.SucceededEmpty
          case Vector(single) => Outcome.Emitted(single)
          case many => throw new IllegalStateException(s"Expected 0 or 1 persisted event, got: $many")
        }
    }
    val after = snapOf(hostSnapshot(testKit, host))
    testKit.stop(host)
    ExecutionResult(before, outcome, after)
  }
}

final class EquipmentHostGracefulStopTckDriverSpec
    extends EquipmentHostGracefulStopEarsContractSpec
    with BeforeAndAfterAll {
  import EquipmentHostGracefulStopEarsContract._
  import EquipmentWave2b3TckHarness._

  private val testKit = newTestKit("EquipmentHostGracefulStopTckDriverSpec")

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def snapOf(v: EquipmentHostView): StateSnapshot =
    StateSnapshot(
      authGen = v.authoritativeGenerations.system,
      execState = v.executionState.toString,
      inFlightHookActive = false,
      occupancy = v.occupancyPhase.toString,
      transitionEpoch = v.transitionEpoch
    )

  override protected def driveGracefulStop(w: Witness): ExecutionResult = {
    val (host, behavior, hostPid) = spawnAndDriveHostToState(
      testKit = testKit,
      targetExecState = w.state.execState,
      targetAuthGen = w.state.authGen,
      targetTransitionEpoch = w.state.transitionEpoch,
      capabilitySupported = w.capabilitySupported,
      commandKind = LifecycleCommandKind.GracefulStop,
      failDecodeFlag = new AtomicBoolean(false)
    )
    val before = snapOf(hostSnapshot(testKit, host))
    val eventsBefore = persistedEventNames(testKit, hostPid).size
    val token = buildTokenForHost(
      isAreaOpsScope = w.isAreaOpsScope,
      tokenWorkOrderMatches = w.tokenWorkOrderMatches,
      tokenLotMatches = w.tokenLotMatches,
      tokenAreaMatches = w.tokenAreaMatches,
      opsActionAllowed = w.opsActionAllowed,
      opsTtlCompliant = w.opsTtlCompliant,
      tokenProofValid = w.tokenProofValid,
      tokenNotExpired = w.tokenNotExpired,
      tokenGen = w.tokenGen,
      kind = LifecycleCommandKind.GracefulStop
    )
    val outcome: Outcome = runHostLifecycleCommand(testKit, host, behavior, GracefulStopCommand(token, _)) match {
      case Left(code) => Outcome.Rejected(code)
      case Right(()) =>
        val delta = persistedEventNames(testKit, hostPid).drop(eventsBefore)
        delta match {
          case Vector() => Outcome.SucceededEmpty
          case Vector(single) => Outcome.Emitted(single)
          case many => throw new IllegalStateException(s"Expected 0 or 1 persisted event, got: $many")
        }
    }
    val after = snapOf(hostSnapshot(testKit, host))
    testKit.stop(host)
    ExecutionResult(before, outcome, after)
  }
}

final class EquipmentManagerDrainAreaTckDriverSpec
    extends EquipmentManagerDrainAreaEarsContractSpec
    with BeforeAndAfterAll {
  import EquipmentManagerDrainAreaEarsContract._
  import EquipmentWave2b3TckHarness._

  private val testKit = newTestKit("EquipmentManagerDrainAreaTckDriverSpec")

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def snapOf(v: EquipmentManagerView): StateSnapshot =
    StateSnapshot(
      admissionMode = v.admissionMode.toString,
      authGen = v.authoritativeGenerations.areaGen(v.areaId),
      fanoutHookActive = v.fanoutHookActive,
      genSyncPhase = v.genSyncPhase.toString,
      heldVerificationCount = v.heldVerificationCount.toLong,
      inFlightCount = v.inFlightCount.toLong,
      maintenanceMode = v.maintenanceMode.name,
      maxBatchItems = v.capacity.maxBatchItems,
      maxBytes = v.capacity.maxBytes,
      maxConcurrentBatches = v.capacity.maxConcurrentBatches.toLong,
      maxItems = v.capacity.maxItems,
      occupancyMode = v.occupancyMode.toString,
      pendingHostAcks = v.pendingFanoutHosts.size.toLong,
      queuedCount = v.queuedCount.toLong,
      usedBytes = v.usedBytes,
      usedItems = v.usedItems
    )

  override protected def driveDrainArea(w: Witness): ExecutionResult = {
    val ctx = setupManagerForState(
      testKit = testKit,
      admissionMode = w.state.admissionMode,
      maintenanceMode = w.state.maintenanceMode,
      authGen = w.state.authGen,
      genSyncPhase = w.state.genSyncPhase,
      fanoutHookActive = w.state.fanoutHookActive,
      pendingHostAcks = w.state.pendingHostAcks,
      maxItems = w.state.maxItems,
      maxBytes = w.state.maxBytes,
      maxBatchItems = w.state.maxBatchItems,
      maxConcurrentBatches = w.state.maxConcurrentBatches,
      queuedCount = w.state.queuedCount,
      inFlightCount = w.state.inFlightCount,
      heldVerificationCount = w.state.heldVerificationCount,
      usedItems = w.state.usedItems,
      usedBytes = w.state.usedBytes,
      gate1PassFlag = new AtomicBoolean(true)
    )
    val before = snapOf(managerSnapshot(testKit, ctx.manager))
    val mgrPid = EquipmentManager.persistenceIdFor(ctx.areaId)
    val eventsBefore = persistedEventNames(testKit, mgrPid).size
    val role = if (w.operatorAuthorized) ControlPlaneRole.ControlOperator else ControlPlaneRole.MonitorReadOnly
    val opId = if (w.operatorPresent) "op-tck-drain" else ""
    val reason = if (w.reasonPresent) "planned-patch-tck" else ""
    val probe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
    ctx.manager ! DrainAreaCommand(opId, role, reason, probe.ref)
    val outcome: Outcome = probe.receiveMessage() match {
      case Left(code) => Outcome.Rejected(normalizeRejectCode(code.businessCode))
      case Right(_) =>
        val delta = persistedEventNames(testKit, mgrPid).drop(eventsBefore)
        delta match {
          case Vector() => Outcome.SucceededEmpty
          case Vector(single) => Outcome.Emitted(single)
          case many => throw new IllegalStateException(s"Expected 0 or 1 persisted event, got: $many")
        }
    }
    val after = snapOf(managerSnapshot(testKit, ctx.manager))
    testKit.stop(ctx.manager)
    ExecutionResult(before, outcome, after)
  }
}

final class EquipmentManagerResumeAreaTckDriverSpec
    extends EquipmentManagerResumeAreaEarsContractSpec
    with BeforeAndAfterAll {
  import EquipmentManagerResumeAreaEarsContract._
  import EquipmentWave2b3TckHarness._

  private val testKit = newTestKit("EquipmentManagerResumeAreaTckDriverSpec")

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def snapOf(v: EquipmentManagerView): StateSnapshot =
    StateSnapshot(
      admissionMode = v.admissionMode.toString,
      authGen = v.authoritativeGenerations.areaGen(v.areaId),
      fanoutHookActive = v.fanoutHookActive,
      genSyncPhase = v.genSyncPhase.toString,
      heldVerificationCount = v.heldVerificationCount.toLong,
      inFlightCount = v.inFlightCount.toLong,
      maintenanceMode = v.maintenanceMode.name,
      maxBatchItems = v.capacity.maxBatchItems,
      maxBytes = v.capacity.maxBytes,
      maxConcurrentBatches = v.capacity.maxConcurrentBatches.toLong,
      maxItems = v.capacity.maxItems,
      occupancyMode = v.occupancyMode.toString,
      pendingHostAcks = v.pendingFanoutHosts.size.toLong,
      queuedCount = v.queuedCount.toLong,
      usedBytes = v.usedBytes,
      usedItems = v.usedItems
    )

  override protected def driveResumeArea(w: Witness): ExecutionResult = {
    val ctx = setupManagerForState(
      testKit = testKit,
      admissionMode = w.state.admissionMode,
      maintenanceMode = w.state.maintenanceMode,
      authGen = w.state.authGen,
      genSyncPhase = w.state.genSyncPhase,
      fanoutHookActive = w.state.fanoutHookActive,
      pendingHostAcks = w.state.pendingHostAcks,
      maxItems = w.state.maxItems,
      maxBytes = w.state.maxBytes,
      maxBatchItems = w.state.maxBatchItems,
      maxConcurrentBatches = w.state.maxConcurrentBatches,
      queuedCount = w.state.queuedCount,
      inFlightCount = w.state.inFlightCount,
      heldVerificationCount = w.state.heldVerificationCount,
      usedItems = w.state.usedItems,
      usedBytes = w.state.usedBytes,
      gate1PassFlag = new AtomicBoolean(true)
    )
    val before = snapOf(managerSnapshot(testKit, ctx.manager))
    val mgrPid = EquipmentManager.persistenceIdFor(ctx.areaId)
    val eventsBefore = persistedEventNames(testKit, mgrPid).size
    val role = if (w.operatorAuthorized) ControlPlaneRole.ControlOperator else ControlPlaneRole.MonitorReadOnly
    val opId = if (w.operatorPresent) "op-tck-resume" else ""
    val reason = if (w.reasonPresent) "patch-verified-tck" else ""
    val probe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
    ctx.manager ! ResumeAreaCommand(opId, role, reason, probe.ref)
    val outcome: Outcome = probe.receiveMessage() match {
      case Left(code) => Outcome.Rejected(normalizeRejectCode(code.businessCode))
      case Right(_) =>
        val delta = persistedEventNames(testKit, mgrPid).drop(eventsBefore)
        delta match {
          case Vector() => Outcome.SucceededEmpty
          case Vector(single) => Outcome.Emitted(single)
          case many => throw new IllegalStateException(s"Expected 0 or 1 persisted event, got: $many")
        }
    }
    val after = snapOf(managerSnapshot(testKit, ctx.manager))
    testKit.stop(ctx.manager)
    ExecutionResult(before, outcome, after)
  }
}

final class EquipmentManagerRegisterBatchTckDriverSpec
    extends EquipmentManagerRegisterBatchEarsContractSpec
    with BeforeAndAfterAll {
  import EquipmentManagerRegisterBatchEarsContract._
  import EquipmentWave2b3TckHarness._

  private val testKit = newTestKit("EquipmentManagerRegisterBatchTckDriverSpec")

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def snapOf(v: EquipmentManagerView): StateSnapshot =
    StateSnapshot(
      admissionMode = v.admissionMode.toString,
      authGen = v.authoritativeGenerations.areaGen(v.areaId),
      fanoutHookActive = v.fanoutHookActive,
      genSyncPhase = v.genSyncPhase.toString,
      heldVerificationCount = v.heldVerificationCount.toLong,
      inFlightCount = v.inFlightCount.toLong,
      maintenanceMode = v.maintenanceMode.name,
      maxBatchItems = v.capacity.maxBatchItems,
      maxBytes = v.capacity.maxBytes,
      maxConcurrentBatches = v.capacity.maxConcurrentBatches.toLong,
      maxItems = v.capacity.maxItems,
      occupancyMode = v.occupancyMode.toString,
      pendingHostAcks = v.pendingFanoutHosts.size.toLong,
      queuedCount = v.queuedCount.toLong,
      usedBytes = v.usedBytes,
      usedItems = v.usedItems
    )

  override protected def driveRegisterBatch(w: Witness): ExecutionResult = {
    val gate1Flag = new AtomicBoolean(true)
    val ctx = setupManagerForState(
      testKit = testKit,
      admissionMode = w.state.admissionMode,
      maintenanceMode = w.state.maintenanceMode,
      authGen = w.state.authGen,
      genSyncPhase = w.state.genSyncPhase,
      fanoutHookActive = w.state.fanoutHookActive,
      pendingHostAcks = w.state.pendingHostAcks,
      maxItems = w.state.maxItems,
      maxBytes = w.state.maxBytes,
      maxBatchItems = w.state.maxBatchItems,
      maxConcurrentBatches = w.state.maxConcurrentBatches,
      queuedCount = w.state.queuedCount,
      inFlightCount = w.state.inFlightCount,
      heldVerificationCount = w.state.heldVerificationCount,
      usedItems = w.state.usedItems,
      usedBytes = w.state.usedBytes,
      gate1PassFlag = gate1Flag
    )
    val before = snapOf(managerSnapshot(testKit, ctx.manager))
    val mgrPid = EquipmentManager.persistenceIdFor(ctx.areaId)
    val eventsBefore = persistedEventNames(testKit, mgrPid).size
    gate1Flag.set(w.gate1Passed)
    val pbName =
      if (w.duplicateRegistration)
        ctx.existingPbId.getOrElse {
          if (w.state.usedItems > 0L || w.state.usedBytes > 0L)
            fail("R-34: duplicateRegistration witness had seeded capacity but existingPbId was None")
          "pb-unseeded-empty-area"
        }
      else s"pb-new-${UUID.randomUUID().toString.take(8)}"
    val pid = ProcessBatchId(pbName)
    val manifest = BatchManifest(pid, OrigLotId, LotIdVal, w.itemCount, 100L, Vector.empty)
    val input = WholeBatchInput(s"payload-$pbName", manifest)
    val pb = ProcessBatch[WholeBatchInput[String], String](pid, WoId, OrigLotId, LotIdVal, ctx.areaId, input)
    val reg = AreaBatchRegistration(pb, w.byteSize, GroupKey("grp-tck"))
    val probe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
    ctx.manager ! RegisterBatchCommand(reg, EquipmentId("eq-1"), probe.ref)
    val outcome: Outcome = probe.receiveMessage() match {
      case Left(code) => Outcome.Rejected(normalizeRejectCode(code.businessCode))
      case Right(_) =>
        val delta = persistedEventNames(testKit, mgrPid).drop(eventsBefore)
        delta match {
          case Vector() => Outcome.SucceededEmpty
          case Vector(single) => Outcome.Emitted(single)
          case many => throw new IllegalStateException(s"Expected 0 or 1 persisted event, got: $many")
        }
    }
    val after = snapOf(managerSnapshot(testKit, ctx.manager))
    testKit.stop(ctx.manager)
    ExecutionResult(before, outcome, after)
  }
}

final class EquipmentHostReportMaterialDepartedTckDriverSpec
    extends EquipmentHostReportMaterialDepartedEarsContractSpec
    with BeforeAndAfterAll {
  import EquipmentHostReportMaterialDepartedEarsContract._
  import EquipmentWave2b3TckHarness._

  private val testKit = newTestKit("EquipmentHostReportMaterialDepartedTckDriverSpec")

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def snapOf(v: EquipmentHostView): StateSnapshot =
    StateSnapshot(
      enteredAtMillis = v.provenanceAnchor.map(_.enteredAtMillis).getOrElse(0L),
      epochValid = v.epochValid,
      execState = v.executionState.toString,
      inFlightHookActive = false,
      occupancy = v.occupancyPhase.toString,
      taskRunEpoch = v.taskRunEpoch
    )

  private def parseExecState(name: String): EquipmentState =
    EquipmentState.all
      .find(_.toString == name)
      .getOrElse(
        throw new IllegalArgumentException(s"Unknown EquipmentState: $name")
      )

  private def parseOccupancyPhase(name: String): OccupancyPhase =
    OccupancyPhase.all
      .find(_.toString == name)
      .getOrElse(
        throw new IllegalArgumentException(s"Unknown OccupancyPhase: $name")
      )

  private def buildHandoff(
      w: Witness,
      activePb: ProcessBatchId,
      activeEab: EquipmentAreaBatchId
  ): Option[CustodyHandoffProof] = w.custodyHandoffKind match {
    case CustodyHandoffProof.NoneName => None
    case CustodyHandoffProof.ReservedDestinationName =>
      val leaseExpiresAt =
        if (w.handoffReservationFresh) w.departedAtMillis + 60000L else w.departedAtMillis
      val pb =
        if (w.handoffBatchMatches) activePb else ProcessBatchId("pb-handoff-mismatch")
      Some(
        CustodyHandoffProof.ReservedDestination(
          reservationId = CustodyReservationId("res-tck-dep-1"),
          destinationRef = CustodyLocationRef("custody:pool-tck-1:slot-1"),
          processBatchId = pb,
          equipmentAreaBatchId = activeEab,
          leaseExpiresAtMillis = leaseExpiresAt
        )
      )
    case CustodyHandoffProof.TerminalVerifiedExitName =>
      val role =
        if (w.terminalExitOperatorAuthorized) ControlPlaneRole.ControlOperator
        else ControlPlaneRole.MonitorReadOnly
      val opId = if (w.terminalExitOperatorPresent) "op-tck-exit" else ""
      val rsn = if (w.terminalExitReasonPresent) "verified-terminal-exit" else ""
      Some(
        CustodyHandoffProof.TerminalVerifiedExit(
          actor = ControlActorContext(opId, role, rsn),
          exitRef = Some("exit-doc-tck-1")
        )
      )
    case other =>
      throw new IllegalArgumentException(s"Unknown custodyHandoffKind: $other")
  }

  override protected def driveReportMaterialDeparted(w: Witness): ExecutionResult = {
    val eqId = EquipmentId(s"eq-dep-${UUID.randomUUID().toString.take(8)}")
    val hostPid = EquipmentHost.persistenceIdFor(AreaIdVal, eqId)
    val activeEab = EquipmentAreaBatchId("eab-dep-tck-1")
    val activePb = ProcessBatchId("pb-dep-tck-1")
    val occPhase = parseOccupancyPhase(w.state.occupancy)
    val execState = parseExecState(w.state.execState)
    val hasTask = occPhase != OccupancyPhase.Available
    val departures =
      if (w.alreadyApplied) Vector((activeEab, w.evEpoch)) else Vector.empty
    val occupancy = OccupancyLifecycle
      .fromPersisted(
        phase = occPhase,
        activeAreaBatchId = if (hasTask) Some(activeEab) else None,
        taskRunEpoch = w.state.taskRunEpoch,
        epochValid = w.state.epochValid,
        departures = departures,
        conditionings = Vector.empty,
        maxHistorySize = 64
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)
    val codec = new ToggleDecodeCodec(new AtomicBoolean(false))
    val frozenPayload = codec.encode("dep-payload").fold(e => throw new IllegalStateException(e.toString), identity)
    val activeTask =
      if (hasTask)
        Some(
          HostActiveTaskContext(
            workOrderId = WoId,
            lotId = LotIdVal,
            processBatchId = activePb,
            nodeId = NodeIdVal,
            equipmentAreaBatchId = activeEab,
            startGen = TokenGenerations(1L, 1L, 1L, 1L),
            frozenPayload = frozenPayload,
            itemCount = Some(10L)
          )
        )
      else None
    val anchor =
      if (hasTask || w.state.enteredAtMillis > 0L)
        Some(EquipmentProvenanceAnchor(eqId, AreaIdVal, activeEab, w.state.enteredAtMillis, None))
      else None
    val seededState = EquipmentHostState(
      equipmentId = eqId,
      areaId = AreaIdVal,
      executionState = execState,
      occupancy = occupancy,
      activeTask = activeTask,
      provenanceAnchor = anchor
    )
    SnapshotTestKit(testKit.system).persistForRecovery(
      hostPid,
      (SnapshotMeta(1L, w.state.enteredAtMillis), seededState)
    )
    val host = testKit.spawn(
      EquipmentHost[String, String](
        equipmentId = eqId,
        areaId = AreaIdVal,
        behavior = new ControllableHostBehavior(LifecycleCommandKind.all, LifecycleCommandKind.Prepare),
        inputCodec = codec,
        rawFeedbackCodec = new PlainFeedbackCodec(),
        proofVerifier = Verifier,
        settings = hostSettingsWithCustody(w.requireCustodyReservation),
        clock = () => Instant.ofEpochMilli(w.departedAtMillis)
      )
    )
    val before = snapOf(hostSnapshot(testKit, host))
    val eventsBefore = persistedEventNames(testKit, hostPid).size
    val evEq = if (w.equipmentMatches) eqId else EquipmentId("eq-dep-wrong")
    val evEab = if (w.alreadyApplied || w.batchMatches) activeEab else EquipmentAreaBatchId("eab-dep-wrong")
    val ev = MaterialDeparted(
      equipmentId = evEq,
      areaBatchId = evEab,
      taskRunEpoch = w.evEpoch,
      needsPostConditioning = w.needsPostConditioning,
      atMillis = w.departedAtMillis
    )
    val handoffOpt = buildHandoff(w, activePb, activeEab)
    val probe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
    host ! ReportMaterialDeparted(ev, probe.ref, handoffOpt)
    val outcome: Outcome = probe.receiveMessage() match {
      case Left(code) => Outcome.Rejected(normalizeRejectCode(code.businessCode))
      case Right(_) =>
        val delta = persistedEventNames(testKit, hostPid).drop(eventsBefore)
        delta match {
          case Vector() => Outcome.SucceededEmpty
          case Vector(single) => Outcome.Emitted(single)
          case many => throw new IllegalStateException(s"Expected 0 or 1 persisted event, got: $many")
        }
    }
    val after = snapOf(hostSnapshot(testKit, host))
    testKit.stop(host)
    ExecutionResult(before, outcome, after)
  }
}

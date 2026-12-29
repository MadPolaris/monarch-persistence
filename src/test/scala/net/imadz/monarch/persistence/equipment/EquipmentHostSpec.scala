package net.imadz.monarch.persistence.equipment

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

class EquipmentHostSpec extends AnyWordSpec with Matchers with BeforeAndAfterAll with ScalaFutures with Eventually {

  private val testConfig =
    EventSourcedBehaviorTestKit.config.withFallback(ConfigFactory.load())

  private val testKit = ActorTestKit("EquipmentHostSpec", testConfig)

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private val codecSettings: PayloadCodecSettings = PayloadCodecSettings.create(4096).toOption.get

  private final class StringPayloadCodec(
      override val codecTypeId: String,
      override val currentSchemaVersion: Int = 1,
      override val minReadableSchemaVersion: Int = 1,
      settings: PayloadCodecSettings = codecSettings
  ) extends BoundedPayloadCodec[String](settings) {
    override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] =
      Right(value.getBytes(UTF_8))
    override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
      Right(new String(bytes, UTF_8))
  }

  private val inputCodec = new StringPayloadCodec("host.test.input")
  private val fbCodec    = new StringPayloadCodec("host.test.feedback")

  private val (signer, pubEntry) = JcaAsymmetricProof.generateEcdsaP256("cp-1", "k1").toOption.get
  private val verifier           = new KeyRingProofVerifier("cp-1", Vector(pubEntry))
  private val baseTime           = Instant.parse("2026-12-23T10:00:00Z")
  private val areaId             = AreaId("area-alpha")
  private val woId               = WorkOrderId("wo-alpha")
  private val lot1               = LotId("lot-1")
  private val lot2               = LotId("lot-2")
  private val node1              = NodeId("node-1")

  private def defaultSettings(
      heartbeatTimeout: FiniteDuration = 5.seconds,
      feedbackAckRetryInterval: FiniteDuration = 5.seconds,
      passivateRetryBackoff: FiniteDuration = 50.millis,
      passivateMaxRetries: Int = 2,
      transitionTimeout: Option[FiniteDuration] = None,
      requireCustodyReservation: Boolean = false
  ): EquipmentHostSettings =
    EquipmentHostSettings
      .create(
        payloadCodecSettings = codecSettings,
        heartbeatTimeout = heartbeatTimeout,
        feedbackAckRetryInterval = feedbackAckRetryInterval,
        passivateRetryBackoff = passivateRetryBackoff,
        passivateMaxRetries = passivateMaxRetries,
        transitionTimeout = transitionTimeout,
        snapshotEvery = 10,
        keepNSnapshots = 2,
        requireCustodyReservation = requireCustodyReservation
      )
      .toOption
      .get

  private def mintLotToken(
      cp: ControlPlaneLedger,
      lot: LotId,
      now: Instant = baseTime,
      ttlSeconds: Long = 600L
  ): FencingToken =
    cp.issueToken(LotTokenScope(woId, lot, Some(areaId)), now.plusSeconds(ttlSeconds), signer, now).toOption.get.token

  private def mintOpsToken(
      cp: ControlPlaneLedger,
      actions: Set[LifecycleCommandKind],
      now: Instant = baseTime,
      ttlMinutes: Long = 5L
  ): FencingToken = {
    val scope = AreaOpsTokenScope.create(areaId, "emergency-ops", actions, ttlMinutes.minutes).toOption.get
    cp.issueToken(scope, now.plusSeconds(ttlMinutes * 60L), signer, now).toOption.get.token
  }

  private final class StubBehavior(
      override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
  ) extends EquipmentBehavior[String, String] {

    val prepareHandler      = new AtomicReference[String => Future[Either[RejectCode, Unit]]](_ => Future.successful(Right(())))
    val startHandler        = new AtomicReference[(String, Report) => Future[Either[RejectCode, Option[ExternalTicketRef]]]](
      (_, r) => {
        capturedReport.set(r)
        Future.successful(Right(Some(ExternalTicketRef("ext-ticket-1"))))
      }
    )
    val pauseHandler        = new AtomicReference[() => Future[Either[RejectCode, Unit]]](() => Future.successful(Right(())))
    val resumeHandler       = new AtomicReference[() => Future[Either[RejectCode, Unit]]](() => Future.successful(Right(())))
    val gracefulStopHandler = new AtomicReference[() => Future[Either[RejectCode, Unit]]](() => Future.successful(Right(())))
    val abortHandler        = new AtomicReference[() => Future[Either[RejectCode, Unit]]](() => Future.successful(Right(())))
    val passivateHandler    = new AtomicReference[() => Future[Either[RejectCode, Unit]]](() => Future.successful(Right(())))
    val recoveryHandler     = new AtomicReference[RecoveryContext[String] => Future[Either[RejectCode, Unit]]](_ => Future.successful(Right(())))

    val capturedReport  = new AtomicReference[Report]()
    val abortCalls      = new AtomicInteger(0)
    val passivateCalls  = new AtomicInteger(0)
    val recoveryContexts = new CopyOnWriteArrayList[RecoveryContext[String]]()

    override def prepare(in: String): Future[Either[RejectCode, Unit]] =
      prepareHandler.get()(in)

    override def start(in: String, report: Report): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      startHandler.get()(in, report)

    override def pause(): Future[Either[RejectCode, Unit]] =
      pauseHandler.get()()

    override def resume(): Future[Either[RejectCode, Unit]] =
      resumeHandler.get()()

    override def gracefulStop(): Future[Either[RejectCode, Unit]] =
      gracefulStopHandler.get()()

    override def abort(): Future[Either[RejectCode, Unit]] = {
      abortCalls.incrementAndGet()
      abortHandler.get()()
    }

    override def onPassivate(): Future[Either[RejectCode, Unit]] = {
      passivateCalls.incrementAndGet()
      passivateHandler.get()()
    }

    override def onRecoveryCompleted(ctx: RecoveryContext[String]): Future[Either[RejectCode, Unit]] = {
      recoveryContexts.add(ctx)
      recoveryHandler.get()(ctx)
    }
  }

  private final class RecordingCallbacks {
    val capacityReleases = new CopyOnWriteArrayList[(EquipmentId, EquipmentAreaBatchId, Long)]()
    val prepareRejects   = new CopyOnWriteArrayList[PrepareRejectionFact]()
    val deliveredOutbox  = new CopyOnWriteArrayList[HostFeedbackEnvelope]()
    val progressReports  = new CopyOnWriteArrayList[(EquipmentId, EquipmentAreaBatchId, String)]()
    val heartbeatLosses  = new CopyOnWriteArrayList[(EquipmentId, EquipmentAreaBatchId, Long, String)]()
    val keepAliveAlerts  = new CopyOnWriteArrayList[(EquipmentId, RejectCode)]()

    def toCallbacks: EquipmentHostCallbacks[String] =
      EquipmentHostCallbacks[String](
        onCapacityReleased = (e, b, ep) => capacityReleases.add((e, b, ep)),
        onPrepareRejected = fact => prepareRejects.add(fact),
        onDeliverFeedback = env => deliveredOutbox.add(env),
        onProgressReport = (e, b, raw) => progressReports.add((e, b, raw)),
        onHeartbeatLost = (e, b, ep, r) => heartbeatLosses.add((e, b, ep, r)),
        onDangerousKeepAliveAlert = (e, c) => keepAliveAlerts.add((e, c))
      )
  }

  private def spawnHost(
      eqId: EquipmentId,
      behavior: EquipmentBehavior[String, String],
      settings: EquipmentHostSettings = defaultSettings(),
      callbacks: EquipmentHostCallbacks[String] = EquipmentHostCallbacks[String](),
      inCodec: PayloadCodec[String] = inputCodec,
      clock: () => Instant = () => baseTime
  ) =
    testKit.spawn(
      EquipmentHost[String, String](
        equipmentId = eqId,
        areaId = areaId,
        behavior = behavior,
        inputCodec = inCodec,
        rawFeedbackCodec = fbCodec,
        proofVerifier = verifier,
        settings = settings,
        callbacks = callbacks,
        clock = clock
      )
    )

  private def querySnapshot(host: akka.actor.typed.ActorRef[EquipmentHostCommand[String, String]]): EquipmentHostView = {
    val probe = testKit.createTestProbe[EquipmentHostView]()
    host ! GetHostSnapshot(probe.ref)
    probe.receiveMessage()
  }

  "EquipmentHostSettings (parameterized blanks, zero hardcoded defaults)" should {
    "validate every duration, retry, and snapshot parameter fail-closed with exact codes" in {
      EquipmentHostSettings.create(codecSettings, 0.millis, 1.second, 1.second, 1, None, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.InvalidHostSettings}:heartbeatTimeout"))
      EquipmentHostSettings.create(codecSettings, 1.second, 0.millis, 1.second, 1, None, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.InvalidHostSettings}:feedbackAckRetryInterval"))
      EquipmentHostSettings.create(codecSettings, 1.second, 1.second, -1.millis, 1, None, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.InvalidHostSettings}:passivateRetryBackoff"))
      EquipmentHostSettings.create(codecSettings, 1.second, 1.second, 1.second, -1, None, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.InvalidHostSettings}:passivateMaxRetries"))
      EquipmentHostSettings.create(codecSettings, 1.second, 1.second, 1.second, 0, Some(0.millis), 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.InvalidHostSettings}:transitionTimeout"))
      EquipmentHostSettings.create(codecSettings, 1.second, 1.second, 1.second, 0, Some(2.seconds), 0, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.InvalidHostSettings}:snapshotEvery"))
      EquipmentHostSettings.create(codecSettings, 1.second, 1.second, 1.second, 0, Some(2.seconds), 10, 0) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.InvalidHostSettings}:keepNSnapshots"))
      EquipmentHostSettings.create(codecSettings, 1.second, 1.second, 1.second, 0, Some(2.seconds), 10, 2, 0) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.InvalidHostSettings}:maxOccupancyHistorySize"))

      val ok = EquipmentHostSettings.create(codecSettings, 2.seconds, 1.second, 50.millis, 0, Some(3.seconds), 10, 2, 64)
      ok.toOption.get.passivateMaxRetries shouldBe 0
      ok.toOption.get.transitionTimeout shouldBe Some(3.seconds)
      ok.toOption.get.maxOccupancyHistorySize shouldBe 64
      ok.toOption.get.requireCustodyReservation shouldBe true
    }
  }

  "W2a1-T1 EquipmentHost[In] 10-state x 4-phase lifecycle, provenance anchors, and fencing" should {

    // @spec: PREP_ADMITTED, PREP_NOT_AVAIL, DEP_TO_POSTCOND, DEP_IDEMPOTENT, PC_RELEASED
    "execute full 10-state lifecycle with 3 physical moments, 5 provenance anchors, and Pause/Resume without rotation" in {
      val eqId     = EquipmentId("eq-full-lifecycle")
      val behavior = new StubBehavior()
      val rec      = new RecordingCallbacks()
      val nowRef   = new AtomicReference[Instant](baseTime)
      val host     = spawnHost(eqId, behavior, callbacks = rec.toCallbacks, clock = () => nowRef.get())

      val cp    = ControlPlaneLedger()
      val tok1  = mintLotToken(cp, lot1)
      val reply = testKit.createTestProbe[HostCommandReply]()

      // Initial Idle && Available state invariants
      val initialView = querySnapshot(host)
      initialView.executionState shouldBe EquipmentState.Idle
      initialView.occupancyPhase shouldBe OccupancyPhase.Available
      initialView.taskRunEpoch shouldBe 0L
      initialView.epochValid shouldBe false
      initialView.transitionEpoch shouldBe 0L
      initialView.heartbeatLost shouldBe false
      initialView.heartbeatLostReason shouldBe None
      initialView.verificationRequired shouldBe false
      initialView.verificationReason shouldBe None

      // Idle -> Preparing -> Ready
      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-1"), node1, EquipmentAreaBatchId("eab-1"), "in-1", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)

      val afterPrepare = querySnapshot(host)
      afterPrepare.executionState shouldBe EquipmentState.Ready
      afterPrepare.occupancyPhase shouldBe OccupancyPhase.Occupied
      afterPrepare.taskRunEpoch shouldBe 1L
      afterPrepare.epochValid shouldBe true
      afterPrepare.transitionEpoch shouldBe 1L
      afterPrepare.heartbeatLost shouldBe false
      afterPrepare.heartbeatLostReason shouldBe None
      afterPrepare.verificationRequired shouldBe false
      afterPrepare.verificationReason shouldBe None
      afterPrepare.activeStartGen shouldBe Some(TokenGenerations(1L, 1L, 1L, 1L))
      afterPrepare.provenanceAnchor shouldBe Some(
        EquipmentProvenanceAnchor(eqId, areaId, EquipmentAreaBatchId("eab-1"), baseTime.toEpochMilli, None)
      )

      // Ready -> Starting -> Running (persists ExternalTicketRef)
      host ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      val afterStart = querySnapshot(host)
      afterStart.externalTicketRef shouldBe Some(ExternalTicketRef("ext-ticket-1"))
      afterStart.transitionEpoch shouldBe 2L

      // ProgressReport stays Running and never enters journal
      val reportFn = behavior.capturedReport.get()
      reportFn(ProgressReport("step-50%")).futureValue shouldBe Right(())
      rec.progressReports.asScala.toVector shouldBe Vector((eqId, EquipmentAreaBatchId("eab-1"), "step-50%"))
      querySnapshot(host).executionState shouldBe EquipmentState.Running

      // Pause with SAME key (Pause != rotation) and Resume with SAME key
      host ! PauseCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Paused)
      host ! ResumeCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)

      // TerminalReport -> Moment 1: ProcessingCompleted (Idle + StoppedAwaitingUnload + Outbox)
      nowRef.set(baseTime.plusSeconds(20))
      reportFn(TerminalReport("done-ok")).futureValue shouldBe Right(())
      val afterTerminal = querySnapshot(host)
      afterTerminal.executionState shouldBe EquipmentState.Idle
      afterTerminal.occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
      afterTerminal.pendingOutboxIds shouldBe Vector(FeedbackId("fb-eq-full-lifecycle-eab-1-e1-term"))
      rec.capacityReleases.asScala.toVector shouldBe Vector.empty

      // Hard precondition: Prepare while StoppedAwaitingUnload rejected with HOST_OCCUPANCY_NOT_AVAILABLE
      host ! PrepareCommand(woId, lot2, ProcessBatchId("pb-2"), node1, EquipmentAreaBatchId("eab-2"), "in-2", mintLotToken(cp, lot2), reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.HostOccupancyNotAvailable}:${OccupancyPhase.StoppedAwaitingUnload}"),
        EquipmentState.Idle
      )

      // Moment 2: MaterialDeparted(needsPostConditioning = true) -> PostConditioning, taskRunEpoch invalidated, departedAt anchor recorded
      val depProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
      val departAt = baseTime.plusSeconds(30).toEpochMilli
      val depEv    = MaterialDeparted(eqId, EquipmentAreaBatchId("eab-1"), 1L, needsPostConditioning = true, departAt)
      host ! ReportMaterialDeparted(depEv, depProbe.ref)
      val depReply = depProbe.receiveMessage()
      depReply match {
        case Right(OccupancyTransitionReply.Applied(lc, released)) =>
          lc.phase shouldBe OccupancyPhase.PostConditioning
          lc.epochValid shouldBe false
          released shouldBe false
        case other => fail(s"Expected Applied(PostConditioning), got $other")
      }
      rec.capacityReleases.asScala.toVector shouldBe Vector.empty
      val afterDepart = querySnapshot(host)
      afterDepart.heartbeatLost shouldBe false
      afterDepart.activeStartGen shouldBe None
      afterDepart.provenanceAnchor shouldBe Some(
        EquipmentProvenanceAnchor(eqId, areaId, EquipmentAreaBatchId("eab-1"), baseTime.toEpochMilli, Some(departAt))
      )

      // Idempotent repeat of MaterialDeparted returns AlreadyApplied
      host ! ReportMaterialDeparted(depEv, depProbe.ref)
      depProbe.receiveMessage() match {
        case Right(OccupancyTransitionReply.AlreadyApplied(lc, released)) =>
          lc.phase shouldBe OccupancyPhase.PostConditioning
          released shouldBe false
        case other => fail(s"Expected AlreadyApplied, got $other")
      }

      // Moment 3: PostConditioningCompleted -> Available + releases capacity
      val condAt = baseTime.plusSeconds(45).toEpochMilli
      val condEv = PostConditioningCompleted(eqId, EquipmentAreaBatchId("eab-1"), 1L, condAt)
      host ! ReportPostConditioningCompleted(condEv, depProbe.ref)
      depProbe.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, released)) =>
          lc.phase shouldBe OccupancyPhase.Available
          released shouldBe true
        case other => fail(s"Expected Applied(Available), got $other")
      }
      rec.capacityReleases.asScala.toVector shouldBe Vector((eqId, EquipmentAreaBatchId("eab-1"), 1L))
    }

    // @spec: GEN_ADVANCED, GEN_IDEMPOTENT, GEN_REGRESSION, PREP_FUTURE_GEN, PREP_OPS_FORBID, ABORT_DISPATCHED, ABORT_ALREADY_LIVE, CABORT_DONE
    "enforce GEN|v1 vs TOK|v1 isolation, jump monotonicity, AreaOpsTokenScope controls, and transitionEpoch Abort preemption" in {
      val eqId     = EquipmentId("eq-fencing-preempt")
      val behavior = new StubBehavior()
      val rec      = new RecordingCallbacks()
      val host     = spawnHost(eqId, behavior, callbacks = rec.toCallbacks)

      val genProbe = testKit.createTestProbe[Either[RejectCode, GenerationUpdateAck]]()
      val reply    = testKit.createTestProbe[HostCommandReply]()

      // GEN|v1 jump rotation 1 -> 5
      val cp0    = ControlPlaneLedger()
      val rot5   = cp0.initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, baseTime, jumpTo = Some(5L)).toOption.get
      val cp5    = rot5.ledger.recordAreaAck(areaId, 5L).toOption.get.ledger
      host ! ApplyGenerationUpdate(rot5.command, genProbe.ref)
      genProbe.receiveMessage() shouldBe Right(GenerationUpdateAck(eqId, RotationScope.AreaScope(areaId), 5L))

      // Idempotent repeat 5 -> 5 succeeds with same ack
      host ! ApplyGenerationUpdate(rot5.command, genProbe.ref)
      genProbe.receiveMessage() shouldBe Right(GenerationUpdateAck(eqId, RotationScope.AreaScope(areaId), 5L))

      // Regressive 5 -> 3 rejected with GENERATION_NOT_MONOTONIC
      val rot3Cmd = UpdateAuthoritativeGeneration(
        RotationScope.AreaScope(areaId),
        3L,
        signer.sign(CanonicalProofPayload.forGenerationUpdate("cp-1", RotationScope.AreaScope(areaId), 3L, baseTime, None)).toOption.get,
        baseTime,
        None
      )
      host ! ApplyGenerationUpdate(rot3Cmd, genProbe.ref)
      genProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.GenerationNotMonotonic))

      // Future token (area gen 6) on TOK|v1 command channel MUST be rejected with TOKEN_FUTURE_GENERATION and MUST NOT mutate authGen!
      val rot6 = cp5.initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, baseTime).toOption.get
      val cp6  = rot6.ledger.recordAreaAck(areaId, 6L).toOption.get.ledger
      val futureTok = mintLotToken(cp6, lot1)
      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-fut"), node1, EquipmentAreaBatchId("eab-fut"), "in", futureTok, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenFutureGeneration),
        EquipmentState.Idle
      )
      querySnapshot(host).authoritativeGenerations.areaGen(areaId) shouldBe 5L

      // AreaOpsTokenScope rejected on Prepare (advance command) with TOKEN_LOT_SCOPE_REQUIRED
      val opsAbortTok = mintOpsToken(cp5, Set(LifecycleCommandKind.Abort, LifecycleCommandKind.Pause))
      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-ops"), node1, EquipmentAreaBatchId("eab-ops"), "in", opsAbortTok, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenLotScopeRequired),
        EquipmentState.Idle
      )

      // Valid gen-5 lot token Prepare -> Start -> Pausing (held in-flight) -> preempted by AreaOps Abort!
      val tok5 = mintLotToken(cp5, lot1)
      val pausePromise = Promise[Either[RejectCode, Unit]]()
      val abortPromise = Promise[Either[RejectCode, Unit]]()
      behavior.pauseHandler.set(() => pausePromise.future)
      behavior.abortHandler.set(() => abortPromise.future)

      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-5"), node1, EquipmentAreaBatchId("eab-5"), "in", tok5, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(tok5, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)

      val pauseReply = testKit.createTestProbe[HostCommandReply]()
      host ! PauseCommand(tok5, pauseReply.ref)
      eventually {
        querySnapshot(host).executionState shouldBe EquipmentState.Pausing
      }

      // Abort preempts Pausing using AreaOpsTokenScope!
      val abortReply = testKit.createTestProbe[HostCommandReply]()
      host ! AbortCommand(opsAbortTok, abortReply.ref)
      eventually {
        querySnapshot(host).executionState shouldBe EquipmentState.Aborting
      }

      // Duplicate Abort while Aborting returns AlreadyApplied without invoking behavior.abort() a second time
      val dupAbortReply = testKit.createTestProbe[HostCommandReply]()
      host ! AbortCommand(opsAbortTok, dupAbortReply.ref)
      dupAbortReply.receiveMessage() shouldBe HostCommandReply.AlreadyApplied(EquipmentState.Aborting)
      behavior.abortCalls.get() shouldBe 1

      // Late completion of preempted pause() MUST be ignored (NEVER transitions back to Paused!)
      pausePromise.success(Right(()))
      querySnapshot(host).executionState shouldBe EquipmentState.Aborting

      // Completing abort transitions to Idle + StoppedAwaitingUnload + Aborted outbox entry
      abortPromise.success(Right(()))
      abortReply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      val finalView = querySnapshot(host)
      finalView.executionState shouldBe EquipmentState.Idle
      finalView.occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
      rec.deliveredOutbox.asScala.lastOption.map(_.completionKind) shouldBe Some(HostCompletionKind.Aborted)
      rec.deliveredOutbox.asScala.lastOption.flatMap(_.uncertainReason) shouldBe Some(EquipmentHostRejectCodes.AbortedOutcomeReason)
    }

    // @spec: PREP_BIG_PAYLOAD, PASS_INITIATED
    "handle Gate-2 PrepareRejected 3-way accounting, P4 payload size reject, HeartbeatLoss, and 3-way Passivation" in {
      val cp   = ControlPlaneLedger()
      val tok1 = mintLotToken(cp, lot1)

      // 1. P4 PAYLOAD_TOO_LARGE rejects Prepare without occupying host
      val tinySettings = PayloadCodecSettings.create(4).toOption.get
      val tinyCodec    = new StringPayloadCodec("host.tiny.input", settings = tinySettings)
      val eqP4         = EquipmentId("eq-p4-limit")
      val hostP4       = spawnHost(eqP4, new StubBehavior(), inCodec = tinyCodec)
      val reply        = testKit.createTestProbe[HostCommandReply]()
      hostP4 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-big"), node1, EquipmentAreaBatchId("eab-big"), "123456789", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.PayloadTooLarge}:actual=9:max=4"),
        EquipmentState.Idle
      )
      querySnapshot(hostP4).occupancyPhase shouldBe OccupancyPhase.Available

      // 2. Gate-2 PrepareRejected 3-way: Retryable -> Available, Harmless -> Available, DangerousKeepAlive -> stays Occupied
      val eqGate2  = EquipmentId("eq-gate2")
      val behGate2 = new StubBehavior()
      val recGate2 = new RecordingCallbacks()
      val hostG2   = spawnHost(eqGate2, behGate2, callbacks = recGate2.toCallbacks)

      behGate2.prepareHandler.set(_ => Future.successful(Left(CoreRejectCodes.retryable("TRANSIENT_IO"))))
      hostG2 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-r"), node1, EquipmentAreaBatchId("eab-r"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.retryable("TRANSIENT_IO"), EquipmentState.Idle)
      val afterRetryPrep = querySnapshot(hostG2)
      afterRetryPrep.occupancyPhase shouldBe OccupancyPhase.Available
      afterRetryPrep.epochValid shouldBe false
      afterRetryPrep.activeAreaBatchId shouldBe None

      behGate2.prepareHandler.set(_ => Future.successful(Left(CoreRejectCodes.harmless("BAD_PARAM"))))
      hostG2 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-h"), node1, EquipmentAreaBatchId("eab-h"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.harmless("BAD_PARAM"), EquipmentState.Idle)
      val afterHarmlessPrep = querySnapshot(hostG2)
      afterHarmlessPrep.occupancyPhase shouldBe OccupancyPhase.Available
      afterHarmlessPrep.epochValid shouldBe false
      afterHarmlessPrep.activeAreaBatchId shouldBe None

      behGate2.prepareHandler.set(_ => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("VALVE_STUCK"))))
      hostG2 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-d"), node1, EquipmentAreaBatchId("eab-d"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("VALVE_STUCK"), EquipmentState.Idle)
      querySnapshot(hostG2).occupancyPhase shouldBe OccupancyPhase.Occupied
      querySnapshot(hostG2).keepAliveAlert shouldBe true
      recGate2.prepareRejects.asScala.map(_.disposition).toVector shouldBe Vector(
        PrepareFailureDisposition.RetrySameStep,
        PrepareFailureDisposition.ConfigFixRequired,
        PrepareFailureDisposition.HoldForVerification
      )
      recGate2.keepAliveAlerts.asScala.toVector shouldBe Vector((eqGate2, CoreRejectCodes.dangerousKeepAlive("VALVE_STUCK")))

      // 3. Heartbeat timeout marks heartbeatLost and keeps Occupied without releasing capacity
      val eqHb  = EquipmentId("eq-heartbeat")
      val behHb = new StubBehavior()
      val recHb = new RecordingCallbacks()
      val hostHb = spawnHost(
        eqHb,
        behHb,
        settings = defaultSettings(heartbeatTimeout = 120.millis),
        callbacks = recHb.toCallbacks
      )
      hostHb ! PrepareCommand(woId, lot1, ProcessBatchId("pb-hb"), node1, EquipmentAreaBatchId("eab-hb"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostHb ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      eventually(timeout(2.seconds)) {
        recHb.heartbeatLosses.asScala.toVector shouldBe Vector(
          (eqHb, EquipmentAreaBatchId("eab-hb"), 1L, EquipmentHostRejectCodes.HeartbeatTimeout)
        )
      }
      val hbView = querySnapshot(hostHb)
      hbView.heartbeatLost shouldBe true
      hbView.occupancyPhase shouldBe OccupancyPhase.Occupied
      recHb.capacityReleases.asScala.toVector shouldBe Vector.empty

      // 4. Passivation 3-way: DangerousKeepAlive stays alive; Retryable retries then stops
      val eqPassKeep  = EquipmentId("eq-pass-keep")
      val behPassKeep = new StubBehavior()
      val recPassKeep = new RecordingCallbacks()
      behPassKeep.passivateHandler.set(() => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("UNSAFE_CLOSE"))))
      val hostKeep = spawnHost(eqPassKeep, behPassKeep, callbacks = recPassKeep.toCallbacks)
      hostKeep ! RequestPassivate(reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.dangerousKeepAlive("UNSAFE_CLOSE"),
        EquipmentState.Idle
      )
      querySnapshot(hostKeep).keepAliveAlert shouldBe true
      recPassKeep.keepAliveAlerts.asScala.toVector shouldBe Vector((eqPassKeep, CoreRejectCodes.dangerousKeepAlive("UNSAFE_CLOSE")))

      val eqPassRetry  = EquipmentId("eq-pass-retry")
      val behPassRetry = new StubBehavior()
      behPassRetry.passivateHandler.set(() => Future.successful(Left(CoreRejectCodes.retryable("CLOSE_BUSY"))))
      val hostRetry = spawnHost(
        eqPassRetry,
        behPassRetry,
        settings = defaultSettings(passivateRetryBackoff = 30.millis, passivateMaxRetries = 2)
      )
      hostRetry ! RequestPassivate(reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      behPassRetry.passivateCalls.get() shouldBe 3
      val respawnRetry = spawnHost(eqPassRetry, new StubBehavior())
      querySnapshot(respawnRetry).keepAliveAlert shouldBe false

      val eqPassOk  = EquipmentId("eq-pass-ok")
      val behPassOk = new StubBehavior()
      val hostOk    = spawnHost(eqPassOk, behPassOk)
      hostOk ! RequestPassivate(reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      behPassOk.passivateCalls.get() shouldBe 1
      val respawnOk = spawnHost(eqPassOk, new StubBehavior())
      querySnapshot(respawnOk).keepAliveAlert shouldBe false
    }

    // @spec: PREP_NO_CAP, ABORT_NO_CAP, PASS_NOT_IDLE, PASS_NOT_AVAIL
    "enforce StartFailed, PauseFailed/ResumeFailed, CapabilityNotSupported, Passivate precondition, and P4 RecoveryDecodeFailed" in {
      val cp    = ControlPlaneLedger()
      val tok1  = mintLotToken(cp, lot1)
      val reply = testKit.createTestProbe[HostCommandReply]()

      // 1. StartFailed -> Idle + stays Occupied + emits UncertainFault to Outbox
      val eqSf  = EquipmentId("eq-start-fail")
      val behSf = new StubBehavior()
      val recSf = new RecordingCallbacks()
      behSf.startHandler.set((_, _) => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("IGNITION_ERR"))))
      val hostSf = spawnHost(eqSf, behSf, callbacks = recSf.toCallbacks)
      hostSf ! PrepareCommand(woId, lot1, ProcessBatchId("pb-sf"), node1, EquipmentAreaBatchId("eab-sf"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostSf ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("IGNITION_ERR"), EquipmentState.Idle)
      val sfView = querySnapshot(hostSf)
      sfView.executionState shouldBe EquipmentState.Idle
      sfView.occupancyPhase shouldBe OccupancyPhase.Occupied
      sfView.verificationRequired shouldBe true
      sfView.verificationReason shouldBe Some("IGNITION_ERR")
      sfView.keepAliveAlert shouldBe true
      sfView.heartbeatLost shouldBe false
      sfView.pendingOutboxIds shouldBe Vector(FeedbackId("fb-eq-start-fail-eab-sf-e1-uncertain"))
      recSf.deliveredOutbox.asScala.lastOption.map(_.completionKind) shouldBe Some(HostCompletionKind.UncertainFault)
      recSf.keepAliveAlerts.asScala.toVector shouldBe Vector((eqSf, CoreRejectCodes.dangerousKeepAlive("IGNITION_ERR")))

      // RequestPassivate while Idle + Occupied rejected with HOST_OCCUPANCY_NOT_AVAILABLE:Occupied
      hostSf ! RequestPassivate(reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.HostOccupancyNotAvailable}:${OccupancyPhase.Occupied}"),
        EquipmentState.Idle
      )

      // 2. PauseFailed (Retryable -> back to Running) & ResumeFailed (DangerousKeepAlive -> Paused + alert) & CapabilityNotSupported
      val eqPr  = EquipmentId("eq-pause-resume-fail")
      val behPr = new StubBehavior(capabilities = LifecycleCommandKind.all - LifecycleCommandKind.GracefulStop)
      val recPr = new RecordingCallbacks()
      val hostPr = spawnHost(eqPr, behPr, callbacks = recPr.toCallbacks)
      hostPr ! PrepareCommand(woId, lot1, ProcessBatchId("pb-pr"), node1, EquipmentAreaBatchId("eab-pr"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostPr ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)

      // RequestPassivate while Running rejected with INVALID_STATE:Running
      hostPr ! RequestPassivate(reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidState}:${EquipmentState.Running}"),
        EquipmentState.Running
      )

      // Unsupported Prepare capability rejected with CAPABILITY_NOT_SUPPORTED:Prepare
      val hostNoPrep = spawnHost(EquipmentId("eq-no-prep-cap"), new StubBehavior(capabilities = LifecycleCommandKind.all - LifecycleCommandKind.Prepare))
      hostNoPrep ! PrepareCommand(woId, lot1, ProcessBatchId("pb-nc"), node1, EquipmentAreaBatchId("eab-nc"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.CapabilityNotSupported}:Prepare"),
        EquipmentState.Idle
      )

      // Unsupported Abort capability rejected with CAPABILITY_NOT_SUPPORTED:Abort
      val hostNoAbort = spawnHost(EquipmentId("eq-no-abort-cap"), new StubBehavior(capabilities = LifecycleCommandKind.all - LifecycleCommandKind.Abort))
      hostNoAbort ! PrepareCommand(woId, lot1, ProcessBatchId("pb-na"), node1, EquipmentAreaBatchId("eab-na"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostNoAbort ! AbortCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.CapabilityNotSupported}:Abort"),
        EquipmentState.Ready
      )

      // Unsupported GracefulStop rejected with CAPABILITY_NOT_SUPPORTED:GracefulStop
      hostPr ! GracefulStopCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.CapabilityNotSupported}:GracefulStop"),
        EquipmentState.Running
      )

      // PauseFailed (Retryable) returns cleanly to Running without keepAliveAlert
      behPr.pauseHandler.set(() => Future.successful(Left(CoreRejectCodes.retryable("PAUSE_BUSY"))))
      hostPr ! PauseCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.retryable("PAUSE_BUSY"), EquipmentState.Running)
      querySnapshot(hostPr).keepAliveAlert shouldBe false

      // Pause succeeds, then ResumeFailed (DangerousKeepAlive) stays Paused, raises verificationRequired & alert WITHOUT polluting heartbeatLost
      behPr.pauseHandler.set(() => Future.successful(Right(())))
      hostPr ! PauseCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Paused)
      behPr.resumeHandler.set(() => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("INTERLOCK_OPEN"))))
      hostPr ! ResumeCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("INTERLOCK_OPEN"), EquipmentState.Paused)
      val prAfterResumeFail = querySnapshot(hostPr)
      prAfterResumeFail.keepAliveAlert shouldBe true
      prAfterResumeFail.heartbeatLost shouldBe false
      prAfterResumeFail.heartbeatLostReason shouldBe None
      prAfterResumeFail.verificationRequired shouldBe true
      prAfterResumeFail.verificationReason shouldBe Some("INTERLOCK_OPEN")
      recPr.keepAliveAlerts.asScala.toVector shouldBe Vector((eqPr, CoreRejectCodes.dangerousKeepAlive("INTERLOCK_OPEN")))

      // Steady Paused host with verificationRequired == true can also be resolved via ConfirmedStoppedAwaitingUnload
      hostPr ! ResolveVerificationCommand(
        VerificationResolution.ConfirmedStoppedAwaitingUnload,
        mintOpsToken(cp, Set(LifecycleCommandKind.Abort)),
        "op-pr",
        "paused-interlock-cleared",
        reply.ref
      )
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      querySnapshot(hostPr).occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload

      // 3. P4 RecoveryDecodeFailed (codecTypeId mismatch on restart raises alert fail-closed)
      val eqBadRec   = EquipmentId("eq-bad-recovery")
      val hostBad1   = spawnHost(eqBadRec, new StubBehavior())
      hostBad1 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-br"), node1, EquipmentAreaBatchId("eab-br"), "ok-data", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      testKit.stop(hostBad1)

      val mismatchCodec = new StringPayloadCodec("host.different.codec")
      val recBad        = new RecordingCallbacks()
      val behBad2       = new StubBehavior()
      spawnHost(eqBadRec, behBad2, callbacks = recBad.toCallbacks, inCodec = mismatchCodec)
      eventually(timeout(2.seconds)) {
        recBad.keepAliveAlerts.asScala.toVector shouldBe Vector(
          (
            eqBadRec,
            CoreRejectCodes.dangerousKeepAlive(
              s"${EquipmentHostRejectCodes.RecoveryDecodeFailed}:${CoreRejectCodes.PayloadManifestMismatch}:expected=host.different.codec:actual=host.test.input"
            )
          )
        )
      }
      behBad2.recoveryContexts.asScala.toVector shouldBe Vector.empty
    }
  }

  "W2a1-T2 Renovated 5 Legacy Probes (Decoupled FeedbackAck Outbox & Three Physical Moments)" should {

    // @spec: DEP_TO_AVAILABLE
    "P1.host.awaitingAckHoldsCapacity (renovated): capacity releases on MaterialDeparted(false) and admits next batch even while FeedbackAck is pending" in {
      val eqId     = EquipmentId("eq-probe-p1")
      val behavior = new StubBehavior()
      val rec      = new RecordingCallbacks()
      val host     = spawnHost(eqId, behavior, callbacks = rec.toCallbacks)
      val cp       = ControlPlaneLedger()
      val tok1     = mintLotToken(cp, lot1)
      val tok2     = mintLotToken(cp, lot2)
      val reply    = testKit.createTestProbe[HostCommandReply]()
      val depProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()

      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-p1-1"), node1, EquipmentAreaBatchId("eab-p1-1"), "batch-1", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      behavior.capturedReport.get()(TerminalReport("res-1")).futureValue shouldBe Right(())

      // StoppedAwaitingUnload blocks next Prepare
      host ! PrepareCommand(woId, lot2, ProcessBatchId("pb-p1-2"), node1, EquipmentAreaBatchId("eab-p1-2"), "batch-2", tok2, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.HostOccupancyNotAvailable}:${OccupancyPhase.StoppedAwaitingUnload}"),
        EquipmentState.Idle
      )

      // Physical departure with needsPostConditioning=false releases capacity WITHOUT waiting for FeedbackAck!
      host ! ReportMaterialDeparted(
        MaterialDeparted(eqId, EquipmentAreaBatchId("eab-p1-1"), 1L, needsPostConditioning = false, baseTime.plusSeconds(10).toEpochMilli),
        depProbe.ref
      )
      depProbe.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, released)) =>
          lc.phase shouldBe OccupancyPhase.Available
          released shouldBe true
        case other => fail(s"Expected Applied(Available, true), got $other")
      }
      rec.capacityReleases.asScala.toVector shouldBe Vector((eqId, EquipmentAreaBatchId("eab-p1-1"), 1L))

      // FeedbackAck is STILL pending in Outbox, yet batch-2 Prepare + Start succeeds immediately!
      querySnapshot(host).pendingOutboxIds shouldBe Vector(FeedbackId("fb-eq-probe-p1-eab-p1-1-e1-term"))
      host ! PrepareCommand(woId, lot2, ProcessBatchId("pb-p1-2"), node1, EquipmentAreaBatchId("eab-p1-2"), "batch-2", tok2, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(tok2, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      querySnapshot(host).pendingOutboxIds shouldBe Vector(FeedbackId("fb-eq-probe-p1-eab-p1-1-e1-term"))
    }

    // @spec: PREP_STALE_GEN
    "P3.handover.awaitingAckBeforeRelease (renovated): shift handover rotation + PostConditioningCompleted releases capacity for next batch without waiting for FeedbackAck" in {
      val eqId     = EquipmentId("eq-probe-p3")
      val behavior = new StubBehavior()
      val rec      = new RecordingCallbacks()
      val host     = spawnHost(eqId, behavior, callbacks = rec.toCallbacks)
      val cp0      = ControlPlaneLedger()
      val tok1     = mintLotToken(cp0, lot1)
      val reply    = testKit.createTestProbe[HostCommandReply]()
      val depProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
      val genProbe = testKit.createTestProbe[Either[RejectCode, GenerationUpdateAck]]()

      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-p3-1"), node1, EquipmentAreaBatchId("eab-p3-1"), "shift-1", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      host ! GracefulStopCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)

      // Shift handover rotates area generation 1 -> 2 while FeedbackAck is still unacknowledged
      val rot2 = cp0.initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, baseTime).toOption.get
      val cp2  = rot2.ledger.recordAreaAck(areaId, 2L).toOption.get.ledger
      host ! ApplyGenerationUpdate(rot2.command, genProbe.ref)
      genProbe.receiveMessage() shouldBe Right(GenerationUpdateAck(eqId, RotationScope.AreaScope(areaId), 2L))

      // MaterialDeparted(true) -> PostConditioning -> PostConditioningCompleted -> Available
      host ! ReportMaterialDeparted(
        MaterialDeparted(eqId, EquipmentAreaBatchId("eab-p3-1"), 1L, needsPostConditioning = true, baseTime.plusSeconds(15).toEpochMilli),
        depProbe.ref
      )
      depProbe.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, released)) =>
          lc.phase shouldBe OccupancyPhase.PostConditioning
          released shouldBe false
        case other => fail(s"Expected PostConditioning, got $other")
      }
      host ! ReportPostConditioningCompleted(
        PostConditioningCompleted(eqId, EquipmentAreaBatchId("eab-p3-1"), 1L, baseTime.plusSeconds(25).toEpochMilli),
        depProbe.ref
      )
      depProbe.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, released)) =>
          lc.phase shouldBe OccupancyPhase.Available
          released shouldBe true
        case other => fail(s"Expected Available, got $other")
      }

      // Old gen-1 key rejected, fresh gen-2 key immediately prepares next batch while old FeedbackAck remains in Outbox
      host ! PrepareCommand(woId, lot2, ProcessBatchId("pb-p3-2"), node1, EquipmentAreaBatchId("eab-p3-2"), "shift-2", mintLotToken(cp0, lot2), reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenStaleGeneration),
        EquipmentState.Idle
      )
      host ! PrepareCommand(woId, lot2, ProcessBatchId("pb-p3-2"), node1, EquipmentAreaBatchId("eab-p3-2"), "shift-2", mintLotToken(cp2, lot2), reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      querySnapshot(host).pendingOutboxIds shouldBe Vector(FeedbackId("fb-eq-probe-p3-eab-p3-1-e1-gstop"))
    }

    "N09a (renovated): unacknowledged Outbox redelivers idempotently with same feedbackId and late FeedbackAck clears Outbox without disturbing active batch 2" in {
      val eqId     = EquipmentId("eq-probe-n09a")
      val behavior = new StubBehavior()
      val rec      = new RecordingCallbacks()
      val host = spawnHost(
        eqId,
        behavior,
        settings = defaultSettings(feedbackAckRetryInterval = 80.millis),
        callbacks = rec.toCallbacks
      )
      val cp       = ControlPlaneLedger()
      val reply    = testKit.createTestProbe[HostCommandReply]()
      val depProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
      val ackProbe = testKit.createTestProbe[Either[RejectCode, Unit]]()

      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-n09a-1"), node1, EquipmentAreaBatchId("eab-n09a-1"), "b1", mintLotToken(cp, lot1), reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(mintLotToken(cp, lot1), reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      behavior.capturedReport.get()(TerminalReport("ok-1")).futureValue shouldBe Right(())

      val expectedFbId = FeedbackId("fb-eq-probe-n09a-eab-n09a-1-e1-term")
      eventually(timeout(2.seconds)) {
        val ids = rec.deliveredOutbox.asScala.map(_.feedbackId).toVector
        ids.size should be >= 3
        ids.distinct shouldBe Vector(expectedFbId)
      }

      // Depart batch 1 and start batch 2 while batch 1 is still unacked
      host ! ReportMaterialDeparted(
        MaterialDeparted(eqId, EquipmentAreaBatchId("eab-n09a-1"), 1L, needsPostConditioning = false, baseTime.plusSeconds(5).toEpochMilli),
        depProbe.ref
      )
      depProbe.receiveMessage()
      host ! PrepareCommand(woId, lot2, ProcessBatchId("pb-n09a-2"), node1, EquipmentAreaBatchId("eab-n09a-2"), "b2", mintLotToken(cp, lot2), reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(mintLotToken(cp, lot2), reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)

      // Late FeedbackAck for batch 1 clears Outbox cleanly without disturbing Running batch 2
      host ! ReceiveFeedbackAck(FeedbackAck(ProcessBatchId("pb-n09a-1"), expectedFbId), ackProbe.ref)
      ackProbe.receiveMessage() shouldBe Right(())
      val viewAfterAck = querySnapshot(host)
      viewAfterAck.pendingOutboxIds shouldBe Vector.empty
      viewAfterAck.executionState shouldBe EquipmentState.Running
      viewAfterAck.activeAreaBatchId shouldBe Some(EquipmentAreaBatchId("eab-n09a-2"))
      viewAfterAck.taskRunEpoch shouldBe 2L
    }

    // @spec: ABORT_IDLE
    "N09d (renovated): ordinary Abort while Idle with pending Outbox FeedbackAck is rejected with INVALID_STATE:Idle without calling behavior.abort or dropping Outbox" in {
      val eqId     = EquipmentId("eq-probe-n09d")
      val behavior = new StubBehavior()
      val rec      = new RecordingCallbacks()
      val host     = spawnHost(eqId, behavior, callbacks = rec.toCallbacks)
      val cp       = ControlPlaneLedger()
      val tok1     = mintLotToken(cp, lot1)
      val reply    = testKit.createTestProbe[HostCommandReply]()

      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-n09d-1"), node1, EquipmentAreaBatchId("eab-n09d-1"), "b1", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      behavior.capturedReport.get()(TerminalReport("ok-1")).futureValue shouldBe Right(())

      host ! AbortCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidState}:${EquipmentState.Idle}"),
        EquipmentState.Idle
      )
      behavior.abortCalls.get() shouldBe 0
      querySnapshot(host).pendingOutboxIds shouldBe Vector(FeedbackId("fb-eq-probe-n09d-eab-n09d-1-e1-term"))
    }

    // @spec: DEP_STALE_EPOCH, PC_STALE_EPOCH
    "N11f (renovated): crash recovery restores pending FeedbackOutbox and ticket context, redelivers same feedbackId, allows next batch after departure, and rejects stale epochs" in {
      val eqId      = EquipmentId("eq-probe-n11f")
      val behavior1 = new StubBehavior()
      val rec1      = new RecordingCallbacks()
      val host1     = spawnHost(
        eqId,
        behavior1,
        settings = defaultSettings(feedbackAckRetryInterval = 80.millis),
        callbacks = rec1.toCallbacks
      )
      val cp       = ControlPlaneLedger()
      val tok1     = mintLotToken(cp, lot1)
      val tok2     = mintLotToken(cp, lot2)
      val reply    = testKit.createTestProbe[HostCommandReply]()
      val depProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()

      // First test Running recovery carries decoded input and ExternalTicketRef
      host1 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-n11f-1"), node1, EquipmentAreaBatchId("eab-n11f-1"), "payload-n11f", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host1 ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      testKit.stop(host1)

      val behavior2 = new StubBehavior()
      val rec2      = new RecordingCallbacks()
      val host2 = spawnHost(
        eqId,
        behavior2,
        settings = defaultSettings(feedbackAckRetryInterval = 80.millis),
        callbacks = rec2.toCallbacks
      )
      eventually(timeout(2.seconds)) {
        behavior2.recoveryContexts.asScala.toVector shouldBe Vector(
          RecoveryContext(EquipmentState.Running, Some("payload-n11f"), Some(ExternalTicketRef("ext-ticket-1")))
        )
      }

      // Complete batch 1, then crash BEFORE FeedbackAck arrives
      val repProbe = testKit.createTestProbe[Either[RejectCode, Unit]]()
      host2 ! ReportFromEquipment(EquipmentAreaBatchId("eab-n11f-1"), 1L, TerminalReport("ok-n11f"), repProbe.ref)
      repProbe.receiveMessage() shouldBe Right(())
      testKit.stop(host2)

      // Restart host3: Outbox must recover and redeliver same feedbackId; Idle recovery receives None input/ticket
      val behavior3 = new StubBehavior()
      val rec3      = new RecordingCallbacks()
      val host3 = spawnHost(
        eqId,
        behavior3,
        settings = defaultSettings(feedbackAckRetryInterval = 80.millis),
        callbacks = rec3.toCallbacks
      )
      val expectedFbId = FeedbackId("fb-eq-probe-n11f-eab-n11f-1-e1-term")
      eventually(timeout(2.seconds)) {
        behavior3.recoveryContexts.asScala.toVector shouldBe Vector(RecoveryContext(EquipmentState.Idle, None, None))
        val delivered = rec3.deliveredOutbox.asScala.map(_.feedbackId).toVector
        delivered.nonEmpty shouldBe true
        delivered.distinct shouldBe Vector(expectedFbId)
      }

      // MaterialDeparted(false) releases capacity -> batch 2 starts; stale epoch 1 rejected with STALE_TASK_RUN_EPOCH
      host3 ! ReportMaterialDeparted(
        MaterialDeparted(eqId, EquipmentAreaBatchId("eab-n11f-1"), 1L, needsPostConditioning = false, baseTime.plusSeconds(60).toEpochMilli),
        depProbe.ref
      )
      depProbe.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, released)) =>
          lc.phase shouldBe OccupancyPhase.Available
          released shouldBe true
        case other => fail(s"Expected Available after recovery departure, got $other")
      }
      host3 ! PrepareCommand(woId, lot2, ProcessBatchId("pb-n11f-2"), node1, EquipmentAreaBatchId("eab-n11f-2"), "batch-2", tok2, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)

      // Stale epoch 1 on PostConditioningCompleted rejected with STALE_TASK_RUN_EPOCH
      host3 ! ReportPostConditioningCompleted(
        PostConditioningCompleted(eqId, EquipmentAreaBatchId("eab-n11f-1"), 1L, baseTime.plusSeconds(65).toEpochMilli),
        depProbe.ref
      )
      depProbe.receiveMessage() shouldBe Left(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.StaleTaskRunEpoch}:expected=2:actual=1")
      )
    }
  }

  "Step 3 Hardening: Edge Transitions, Multi-Outbox Redelivery, Stale Hook/Tick Isolation, and Hook Exceptions" should {

    "schedule heartbeat timer on Running recovery and surface recovery hook Left via keepAliveAlert" in {
      val cp    = ControlPlaneLedger()
      val tok1  = mintLotToken(cp, lot1)
      val reply = testKit.createTestProbe[HostCommandReply]()

      val eqRecHb = EquipmentId("eq-rec-hb")
      val host1   = spawnHost(eqRecHb, new StubBehavior(), settings = defaultSettings(heartbeatTimeout = 5.seconds))
      host1 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-rh1"), node1, EquipmentAreaBatchId("eab-rh1"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host1 ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      testKit.stop(host1)

      val beh2 = new StubBehavior()
      beh2.recoveryHandler.set(_ => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("RECOVERY_VERIFY_ERR"))))
      val rec2 = new RecordingCallbacks()
      val host2 = spawnHost(
        eqRecHb,
        beh2,
        settings = defaultSettings(heartbeatTimeout = 100.millis),
        callbacks = rec2.toCallbacks
      )
      eventually(timeout(2.seconds)) {
        rec2.heartbeatLosses.asScala.toVector shouldBe Vector(
          (eqRecHb, EquipmentAreaBatchId("eab-rh1"), 1L, EquipmentHostRejectCodes.HeartbeatTimeout)
        )
        rec2.keepAliveAlerts.asScala.toVector shouldBe Vector(
          (eqRecHb, CoreRejectCodes.dangerousKeepAlive("RECOVERY_VERIFY_ERR"))
        )
      }
      querySnapshot(host2).heartbeatLost shouldBe true
    }

    // @spec: PREP_NOT_IDLE, ABORT_BAD_TOKEN, DEP_EQ_MISMATCH, DEP_BAD_PHASE, DEP_BAD_TIME, PC_EQ_MISMATCH, PC_IDEMPOTENT
    "enforce ReportFromEquipment epoch/batch/state/codec guards and MaterialDeparted/PostConditioning error & idempotency paths" in {
      val cp       = ControlPlaneLedger()
      val tok1     = mintLotToken(cp, lot1)
      val reply    = testKit.createTestProbe[HostCommandReply]()
      val repProbe = testKit.createTestProbe[Either[RejectCode, Unit]]()
      val depProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()

      val tinyFbCodec = new StringPayloadCodec("host.tiny.fb", settings = PayloadCodecSettings.create(4).toOption.get)
      val eqRep       = EquipmentId("eq-report-guards")
      val beh         = new StubBehavior()
      val host = testKit.spawn(
        EquipmentHost[String, String](
          equipmentId = eqRep,
          areaId = areaId,
          behavior = beh,
          inputCodec = inputCodec,
          rawFeedbackCodec = tinyFbCodec,
          proofVerifier = verifier,
          settings = defaultSettings(),
          callbacks = EquipmentHostCallbacks[String](),
          clock = () => baseTime
        )
      )

      // Invalid state rejections before Prepare
      host ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidState}:${EquipmentState.Idle}"),
        EquipmentState.Idle
      )

      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-rg1"), node1, EquipmentAreaBatchId("eab-rg1"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)

      host ! PauseCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidState}:${EquipmentState.Ready}"),
        EquipmentState.Ready
      )

      host ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)

      host ! PrepareCommand(woId, lot2, ProcessBatchId("pb-rg2"), node1, EquipmentAreaBatchId("eab-rg2"), "in2", mintLotToken(cp, lot2), reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidState}:${EquipmentState.Running}"),
        EquipmentState.Running
      )

      host ! ResumeCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidState}:${EquipmentState.Running}"),
        EquipmentState.Running
      )

      // Abort with ops token lacking Abort action rejected
      val pauseOnlyOps = mintOpsToken(cp, Set(LifecycleCommandKind.Pause))
      host ! AbortCommand(pauseOnlyOps, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenAreaOpsActionForbidden),
        EquipmentState.Running
      )

      // 1. Wrong taskRunEpoch with valid epochValid & matching batchId
      host ! ReportFromEquipment(EquipmentAreaBatchId("eab-rg1"), 99L, ProgressReport("x"), repProbe.ref)
      repProbe.receiveMessage() shouldBe Left(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.StaleTaskRunEpoch}:expected=1:actual=99")
      )

      // 2. Wrong batchId with valid epochValid & matching taskRunEpoch
      host ! ReportFromEquipment(EquipmentAreaBatchId("eab-other"), 1L, ProgressReport("x"), repProbe.ref)
      repProbe.receiveMessage() shouldBe Left(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.StaleTaskRunEpoch}:expected=1:actual=1")
      )

      // 3. Oversized TerminalReport rejected by rawFeedbackCodec without terminating Running
      host ! ReportFromEquipment(EquipmentAreaBatchId("eab-rg1"), 1L, TerminalReport("too-long-payload"), repProbe.ref)
      repProbe.receiveMessage() shouldBe Left(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.PayloadTooLarge}:actual=16:max=4")
      )
      querySnapshot(host).executionState shouldBe EquipmentState.Running

      // 4. Stale HeartbeatCheckTick (wrong epoch while Running) ignored
      host ! HeartbeatCheckTick[String, String](99L)
      querySnapshot(host).heartbeatLost shouldBe false

      // 5. Pause -> ReportFromEquipment rejected with INVALID_STATE:Paused; HeartbeatCheckTick(currentEpoch) ignored while Paused
      host ! PauseCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Paused)
      host ! ReportFromEquipment(EquipmentAreaBatchId("eab-rg1"), 1L, ProgressReport("x"), repProbe.ref)
      repProbe.receiveMessage() shouldBe Left(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidState}:${EquipmentState.Paused}")
      )
      host ! HeartbeatCheckTick[String, String](1L)
      querySnapshot(host).heartbeatLost shouldBe false

      // MaterialDeparted equipment mismatch & invalid occupancy phase while Occupied
      host ! ReportMaterialDeparted(
        MaterialDeparted(EquipmentId("eq-wrong"), EquipmentAreaBatchId("eab-rg1"), 1L, needsPostConditioning = false, 100L),
        depProbe.ref
      )
      depProbe.receiveMessage() shouldBe Left(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidOccupancyTransition}:equipment_mismatch:eq-wrong")
      )
      host ! ReportMaterialDeparted(
        MaterialDeparted(eqRep, EquipmentAreaBatchId("eab-rg1"), 1L, needsPostConditioning = false, 100L),
        depProbe.ref
      )
      depProbe.receiveMessage() shouldBe Left(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidOccupancyTransition}:material_departed_from_${OccupancyPhase.Occupied}")
      )

      // PostConditioningCompleted equipment mismatch
      host ! ReportPostConditioningCompleted(
        PostConditioningCompleted(EquipmentId("eq-wrong"), EquipmentAreaBatchId("eab-rg1"), 1L, 100L),
        depProbe.ref
      )
      depProbe.receiveMessage() shouldBe Left(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidOccupancyTransition}:equipment_mismatch:eq-wrong")
      )

      // Resume -> TerminalReport("ok") -> MaterialDeparted timestamp < enteredAt rejected fail-closed -> MaterialDeparted(true) -> PostConditioningCompleted x2
      host ! ResumeCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      host ! ReportFromEquipment(EquipmentAreaBatchId("eab-rg1"), 1L, TerminalReport("ok"), repProbe.ref)
      repProbe.receiveMessage() shouldBe Right(())

      val badDepartAt = baseTime.minusSeconds(1).toEpochMilli
      host ! ReportMaterialDeparted(
        MaterialDeparted(eqRep, EquipmentAreaBatchId("eab-rg1"), 1L, needsPostConditioning = false, badDepartAt),
        depProbe.ref
      )
      depProbe.receiveMessage() shouldBe Left(
        RejectCode(
          RejectDisposition.Harmless,
          s"${EquipmentHostRejectCodes.InvalidProvenanceTimestamp}:departed=$badDepartAt:entered=${baseTime.toEpochMilli}"
        )
      )
      querySnapshot(host).occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload

      // Same-millisecond boundary (departedAtMillis == enteredAtMillis) is accepted
      host ! ReportMaterialDeparted(
        MaterialDeparted(eqRep, EquipmentAreaBatchId("eab-rg1"), 1L, needsPostConditioning = true, baseTime.toEpochMilli),
        depProbe.ref
      )
      depProbe.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, false)) => lc.phase shouldBe OccupancyPhase.PostConditioning
        case other                                              => fail(s"Expected PostConditioning, got $other")
      }

      // ReportFromEquipment after MaterialDeparted (epochValid == false, same batchId & taskRunEpoch) -> STALE_TASK_RUN_EPOCH
      host ! ReportFromEquipment(EquipmentAreaBatchId("eab-rg1"), 1L, ProgressReport("late"), repProbe.ref)
      repProbe.receiveMessage() shouldBe Left(
        RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.StaleTaskRunEpoch}:expected=1:actual=1")
      )

      val condEv = PostConditioningCompleted(eqRep, EquipmentAreaBatchId("eab-rg1"), 1L, baseTime.plusSeconds(20).toEpochMilli)
      host ! ReportPostConditioningCompleted(condEv, depProbe.ref)
      depProbe.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, true)) => lc.phase shouldBe OccupancyPhase.Available
        case other                                             => fail(s"Expected Applied(Available), got $other")
      }
      host ! ReportPostConditioningCompleted(condEv, depProbe.ref)
      depProbe.receiveMessage() match {
        case Right(OccupancyTransitionReply.AlreadyApplied(lc, false)) => lc.phase shouldBe OccupancyPhase.Available
        case other                                                     => fail(s"Expected AlreadyApplied, got $other")
      }
    }

    "keep outbox timer active until the last pending FeedbackEnvelope is acknowledged and ignore redundant acks/ticks" in {
      val eqOut = EquipmentId("eq-multi-outbox")
      val beh   = new StubBehavior()
      val rec   = new RecordingCallbacks()
      val host = spawnHost(
        eqOut,
        beh,
        settings = defaultSettings(feedbackAckRetryInterval = 60.millis),
        callbacks = rec.toCallbacks
      )
      val cp       = ControlPlaneLedger()
      val tok1     = mintLotToken(cp, lot1)
      val tok2     = mintLotToken(cp, lot2)
      val reply    = testKit.createTestProbe[HostCommandReply]()
      val depProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
      val ackProbe = testKit.createTestProbe[Either[RejectCode, Unit]]()

      // Batch 1 completes without ack
      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-mo1"), node1, EquipmentAreaBatchId("eab-mo1"), "b1", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      beh.capturedReport.get()(TerminalReport("r1")).futureValue shouldBe Right(())
      host ! ReportMaterialDeparted(
        MaterialDeparted(eqOut, EquipmentAreaBatchId("eab-mo1"), 1L, needsPostConditioning = false, baseTime.plusSeconds(5).toEpochMilli),
        depProbe.ref
      )
      depProbe.receiveMessage()

      // Batch 2 completes without ack -> 2 entries in pendingOutbox (sorted order, timer already active)
      host ! PrepareCommand(woId, lot2, ProcessBatchId("pb-mo2"), node1, EquipmentAreaBatchId("eab-mo2"), "b2", tok2, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(tok2, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      beh.capturedReport.get()(TerminalReport("r2")).futureValue shouldBe Right(())

      val fb1 = FeedbackId("fb-eq-multi-outbox-eab-mo1-e1-term")
      val fb2 = FeedbackId("fb-eq-multi-outbox-eab-mo2-e2-term")
      querySnapshot(host).pendingOutboxIds shouldBe Vector(fb1, fb2)

      // Mismatched processBatchId in ReceiveFeedbackAck rejected fail-closed without clearing outbox
      host ! ReceiveFeedbackAck(FeedbackAck(ProcessBatchId("pb-wrong"), fb1), ackProbe.ref)
      ackProbe.receiveMessage() shouldBe Left(
        RejectCode(
          RejectDisposition.Harmless,
          s"${EquipmentHostRejectCodes.FeedbackProcessBatchMismatch}:expected=pb-mo1:actual=pb-wrong"
        )
      )
      querySnapshot(host).pendingOutboxIds shouldBe Vector(fb1, fb2)

      // Ack ONLY fb1 -> Outbox timer MUST remain active so fb2 continues to redeliver
      host ! ReceiveFeedbackAck(FeedbackAck(ProcessBatchId("pb-mo1"), fb1), ackProbe.ref)
      ackProbe.receiveMessage() shouldBe Right(())
      rec.deliveredOutbox.clear()
      eventually(timeout(2.seconds)) {
        val ids = rec.deliveredOutbox.asScala.map(_.feedbackId).toVector
        ids.size should be >= 2
        ids.distinct shouldBe Vector(fb2)
      }

      // Duplicate ack for fb1 is idempotent Right(())
      host ! ReceiveFeedbackAck(FeedbackAck(ProcessBatchId("pb-mo1"), fb1), ackProbe.ref)
      ackProbe.receiveMessage() shouldBe Right(())

      // Ack fb2 -> pendingOutbox becomes empty; extra OutboxRedeliverTick cancels cleanly with no deliveries
      host ! ReceiveFeedbackAck(FeedbackAck(ProcessBatchId("pb-mo2"), fb2), ackProbe.ref)
      ackProbe.receiveMessage() shouldBe Right(())
      rec.deliveredOutbox.clear()
      host ! OutboxRedeliverTick[String, String]()
      querySnapshot(host).pendingOutboxIds shouldBe Vector.empty
      rec.deliveredOutbox.asScala.toVector shouldBe Vector.empty
    }

    // @spec: CABORT_FAILED, CABORT_STALE
    "enforce transitionTimeout, isolate stale cross-batch and cross-transition hooks, and normalize hook exceptions and failed stops" in {
      val cp       = ControlPlaneLedger()
      val tok1     = mintLotToken(cp, lot1)
      val tok2     = mintLotToken(cp, lot2)
      val reply    = testKit.createTestProbe[HostCommandReply]()
      val depProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()

      // 1. transitionTimeout fires when hook stalls, persists alert + bumps transitionEpoch so late hook is ignored without second reply
      val eqTo  = EquipmentId("eq-trans-timeout")
      val behTo = new StubBehavior()
      val recTo = new RecordingCallbacks()
      val prep1 = Promise[Either[RejectCode, Unit]]()
      behTo.prepareHandler.set(_ => prep1.future)
      val hostTo = spawnHost(
        eqTo,
        behTo,
        settings = defaultSettings(transitionTimeout = Some(180.millis)),
        callbacks = recTo.toCallbacks
      )
      hostTo ! PrepareCommand(woId, lot1, ProcessBatchId("pb-to1"), node1, EquipmentAreaBatchId("eab-to1"), "in", tok1, reply.ref)
      val expectedTimeoutCode = CoreRejectCodes.dangerousKeepAlive(s"${EquipmentHostRejectCodes.TransitionTimedOut}:${EquipmentState.Preparing}")
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(expectedTimeoutCode, EquipmentState.Preparing)
      recTo.keepAliveAlerts.asScala.toVector shouldBe Vector((eqTo, expectedTimeoutCode))

      val afterTimeout = querySnapshot(hostTo)
      afterTimeout.executionState shouldBe EquipmentState.Preparing
      afterTimeout.transitionEpoch shouldBe 2L
      afterTimeout.keepAliveAlert shouldBe true
      afterTimeout.verificationRequired shouldBe true
      afterTimeout.verificationReason shouldBe Some(s"${EquipmentHostRejectCodes.TransitionTimedOut}:${EquipmentState.Preparing}")

      // Late completion of timed-out prep1 MUST NOT transition to Ready and MUST NOT send a second reply!
      prep1.success(Right(()))
      querySnapshot(hostTo).executionState shouldBe EquipmentState.Preparing
      reply.expectNoMessage(100.millis)

      // Durability across restart: transitionEpoch, keepAliveAlert, and verificationRequired survive crash
      testKit.stop(hostTo)
      val behToRec  = new StubBehavior()
      val recToRec  = new RecordingCallbacks()
      val hostToRec = spawnHost(
        eqTo,
        behToRec,
        settings = defaultSettings(transitionTimeout = Some(2.seconds)),
        callbacks = recToRec.toCallbacks
      )
      val recoveredTimeoutView = querySnapshot(hostToRec)
      recoveredTimeoutView.executionState shouldBe EquipmentState.Preparing
      recoveredTimeoutView.transitionEpoch shouldBe 2L
      recoveredTimeoutView.keepAliveAlert shouldBe true
      recoveredTimeoutView.verificationRequired shouldBe true

      // Preempt batch 1 Preparing via Abort, depart batch 1, start batch 2 Preparing (same expectedState=Preparing, different taskRunEpoch=2)
      val abortReply = testKit.createTestProbe[HostCommandReply]()
      hostToRec ! AbortCommand(tok1, abortReply.ref)
      abortReply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      hostToRec ! ReportMaterialDeparted(
        MaterialDeparted(eqTo, EquipmentAreaBatchId("eab-to1"), 1L, needsPostConditioning = false, baseTime.plusSeconds(5).toEpochMilli),
        depProbe.ref
      )
      depProbe.receiveMessage()

      val prep2 = Promise[Either[RejectCode, Unit]]()
      behToRec.prepareHandler.set(_ => prep2.future)
      val reply2 = testKit.createTestProbe[HostCommandReply]()
      hostToRec ! PrepareCommand(woId, lot2, ProcessBatchId("pb-to2"), node1, EquipmentAreaBatchId("eab-to2"), "in2", tok2, reply2.ref)
      eventually {
        querySnapshot(hostToRec).executionState shouldBe EquipmentState.Preparing
      }

      // Stale PrepareHookSettled (taskRunEpoch=1, expectedState=Preparing) MUST NOT corrupt batch 2 Preparing!
      val staleToProbe = testKit.createTestProbe[HostCommandReply]()
      hostToRec ! PrepareHookSettled[String, String](1L, 1L, Right(()), staleToProbe.ref)
      querySnapshot(hostToRec).executionState shouldBe EquipmentState.Preparing
      querySnapshot(hostToRec).taskRunEpoch shouldBe 2L
      // Stale TransitionTimeoutTick from batch 1 MUST NOT alert or reply
      hostToRec ! TransitionTimeoutTick[String, String](1L, 1L, EquipmentState.Preparing, Some(staleToProbe.ref))
      recToRec.keepAliveAlerts.asScala.toVector shouldBe Vector.empty

      prep2.success(Right(()))
      reply2.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)

      // 2. Same taskRunEpoch=2, stale PauseHookSettled with older transitionEpoch MUST NOT corrupt current Pausing
      hostToRec ! StartCommand(tok2, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      val pause2 = Promise[Either[RejectCode, Unit]]()
      behToRec.pauseHandler.set(() => pause2.future)
      val pauseReply = testKit.createTestProbe[HostCommandReply]()
      hostToRec ! PauseCommand(tok2, pauseReply.ref)
      eventually {
        querySnapshot(hostToRec).executionState shouldBe EquipmentState.Pausing
      }
      val curTrans = querySnapshot(hostToRec).transitionEpoch
      val staleProbe = testKit.createTestProbe[HostCommandReply]()
      hostToRec ! PauseHookSettled[String, String](2L, curTrans - 1L, Right(()), staleProbe.ref)
      querySnapshot(hostToRec).executionState shouldBe EquipmentState.Pausing
      pause2.success(Right(()))
      pauseReply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Paused)

      // 3. GracefulStop hook returning Left(DangerousKeepAlive) on a fresh host keeps Stopping + Occupied, raises alert, and NEVER fakes StoppedAwaitingUnload
      val eqGstop  = EquipmentId("eq-gstop-fail")
      val behGstop = new StubBehavior()
      val recGstop = new RecordingCallbacks()
      val hostGstop = spawnHost(eqGstop, behGstop, callbacks = recGstop.toCallbacks)
      hostGstop ! PrepareCommand(woId, lot1, ProcessBatchId("pb-gs1"), node1, EquipmentAreaBatchId("eab-gs1"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostGstop ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      behGstop.gracefulStopHandler.set(() => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("GSTOP_ERR"))))
      hostGstop ! GracefulStopCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("GSTOP_ERR"), EquipmentState.Stopping)
      val afterGstopFail = querySnapshot(hostGstop)
      afterGstopFail.executionState shouldBe EquipmentState.Stopping
      afterGstopFail.occupancyPhase shouldBe OccupancyPhase.Occupied
      afterGstopFail.verificationRequired shouldBe true
      afterGstopFail.verificationReason shouldBe Some("GSTOP_ERR")
      afterGstopFail.keepAliveAlert shouldBe true
      afterGstopFail.heartbeatLost shouldBe false
      recGstop.keepAliveAlerts.asScala.toVector shouldBe Vector((eqGstop, CoreRejectCodes.dangerousKeepAlive("GSTOP_ERR")))

      // Escalate failed GracefulStop via Abort -> completes cleanly to Idle + StoppedAwaitingUnload
      hostGstop ! AbortCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      querySnapshot(hostGstop).occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload

      // GracefulStop returning Retryable (non-Dangerous) sets verificationRequired without keepAliveAlert
      val eqGstopR  = EquipmentId("eq-gstop-retry")
      val behGstopR = new StubBehavior()
      val hostGstopR = spawnHost(eqGstopR, behGstopR)
      hostGstopR ! PrepareCommand(woId, lot1, ProcessBatchId("pb-gs2"), node1, EquipmentAreaBatchId("eab-gs2"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostGstopR ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      behGstopR.gracefulStopHandler.set(() => Future.successful(Left(CoreRejectCodes.retryable("GSTOP_BUSY"))))
      hostGstopR ! GracefulStopCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.retryable("GSTOP_BUSY"), EquipmentState.Stopping)
      val afterGstopRetry = querySnapshot(hostGstopR)
      afterGstopRetry.keepAliveAlert shouldBe false
      afterGstopRetry.verificationRequired shouldBe true
      // ResolveVerification(ConfirmedStoppedAwaitingUnload) works from Stopping when verificationRequired == true
      hostGstopR ! ResolveVerificationCommand(
        VerificationResolution.ConfirmedStoppedAwaitingUnload,
        mintOpsToken(cp, Set(LifecycleCommandKind.Abort)),
        "op-gs",
        "confirmed-stopped",
        reply.ref
      )
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      querySnapshot(hostGstopR).occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload

      // 4. Synchronous exception in prepare, failed Future in start, and failed abort hook (stays Aborting + Occupied, retryable via Abort)
      val eqEx  = EquipmentId("eq-hook-ex")
      val behEx = new StubBehavior()
      val recEx = new RecordingCallbacks()
      val hostEx = spawnHost(eqEx, behEx, callbacks = recEx.toCallbacks)

      behEx.prepareHandler.set(_ => throw new IllegalStateException("sync-boom"))
      hostEx ! PrepareCommand(woId, lot1, ProcessBatchId("pb-ex1"), node1, EquipmentAreaBatchId("eab-ex1"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.dangerousKeepAlive(s"${EquipmentHostRejectCodes.PrepareHookException}:IllegalStateException"),
        EquipmentState.Idle
      )
      querySnapshot(hostEx).occupancyPhase shouldBe OccupancyPhase.Occupied

      val eqEx2   = EquipmentId("eq-hook-ex-start")
      val behEx2  = new StubBehavior()
      val recEx2  = new RecordingCallbacks()
      val hostEx2 = spawnHost(eqEx2, behEx2, callbacks = recEx2.toCallbacks)
      behEx2.startHandler.set((_, _) => Future.failed(new RuntimeException("async-boom")))
      hostEx2 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-ex2"), node1, EquipmentAreaBatchId("eab-ex2"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostEx2 ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.dangerousKeepAlive(s"${EquipmentHostRejectCodes.StartHookException}:RuntimeException"),
        EquipmentState.Idle
      )
      recEx2.keepAliveAlerts.asScala.toVector shouldBe Vector(
        (eqEx2, CoreRejectCodes.dangerousKeepAlive(s"${EquipmentHostRejectCodes.StartHookException}:RuntimeException"))
      )

      // Failed abort hook stays Aborting + Occupied, raises DangerousKeepAlive alert, does NOT fake StoppedAwaitingUnload, and allows retry Abort
      val eqAbFail  = EquipmentId("eq-abort-fail")
      val behAbFail = new StubBehavior()
      val recAbFail = new RecordingCallbacks()
      behAbFail.abortHandler.set(() => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("ABORT_STUCK"))))
      val hostAbFail = spawnHost(eqAbFail, behAbFail, callbacks = recAbFail.toCallbacks)
      hostAbFail ! PrepareCommand(woId, lot1, ProcessBatchId("pb-af1"), node1, EquipmentAreaBatchId("eab-af1"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostAbFail ! AbortCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("ABORT_STUCK"), EquipmentState.Aborting)
      val afterAbFail = querySnapshot(hostAbFail)
      afterAbFail.executionState shouldBe EquipmentState.Aborting
      afterAbFail.occupancyPhase shouldBe OccupancyPhase.Occupied
      afterAbFail.verificationRequired shouldBe true
      afterAbFail.verificationReason shouldBe Some("ABORT_STUCK")
      afterAbFail.keepAliveAlert shouldBe true
      afterAbFail.pendingOutboxIds shouldBe Vector.empty
      recAbFail.keepAliveAlerts.asScala.toVector shouldBe Vector((eqAbFail, CoreRejectCodes.dangerousKeepAlive("ABORT_STUCK")))

      // Retry AbortCommand now succeeds (not stuck in AlreadyApplied!) and enters Idle + StoppedAwaitingUnload + Outbox
      behAbFail.abortHandler.set(() => Future.successful(Right(())))
      hostAbFail ! AbortCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      behAbFail.abortCalls.get() shouldBe 2
      querySnapshot(hostAbFail).occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
      recAbFail.deliveredOutbox.asScala.lastOption.map(_.completionKind) shouldBe Some(HostCompletionKind.Aborted)
      recAbFail.deliveredOutbox.asScala.lastOption.flatMap(_.uncertainReason) shouldBe Some(EquipmentHostRejectCodes.AbortedOutcomeReason)

      // Stale settled signals for Start/Resume/GracefulStop/Abort are ignored cleanly
      hostAbFail ! StartHookSettled[String, String](1L, 99L, Right(None), staleProbe.ref)
      hostAbFail ! ResumeHookSettled[String, String](1L, 99L, Right(()), staleProbe.ref)
      hostAbFail ! GracefulStopHookSettled[String, String](1L, 99L, Right(()), staleProbe.ref)
      hostAbFail ! AbortHookSettled[String, String](1L, 99L, Right(()), Some(staleProbe.ref))
      querySnapshot(hostAbFail).executionState shouldBe EquipmentState.Idle

      // Pure EquipmentHostState defensive replay guard on out-of-phase departure/conditioning events
      val emptyHostState = EquipmentHostState.empty(eqAbFail, areaId)
      emptyHostState.applyEvent(
        EquipmentHostEvent.MaterialDepartedRecorded(eqAbFail, areaId, EquipmentAreaBatchId("eab-none"), 1L, needsPostConditioning = false, 100L)
      ).occupancy shouldBe emptyHostState.occupancy
      emptyHostState.applyEvent(
        EquipmentHostEvent.PostConditioningCompletedRecorded(eqAbFail, areaId, EquipmentAreaBatchId("eab-none"), 1L, 100L)
      ).occupancy shouldBe emptyHostState.occupancy
    }

    // @spec: VR_NO_AUDIT, VR_NOT_ELIGIBLE, VR_NOT_STARTED, VR_STOPPED
    "unfreeze (Idle, Occupied) via authenticated ResolveVerificationCommand (ConfirmedNotStarted and ConfirmedStoppedAwaitingUnload)" in {
      val cp          = ControlPlaneLedger()
      val tok1        = mintLotToken(cp, lot1)
      val tok2        = mintLotToken(cp, lot2)
      val opsAbortTok = mintOpsToken(cp, Set(LifecycleCommandKind.Abort))
      val reply       = testKit.createTestProbe[HostCommandReply]()
      val depProbe    = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()

      // 1. PrepareRejected(DangerousKeepAlive) -> (Idle, Occupied) -> ResolveVerification(ConfirmedNotStarted) -> (Idle, Available) + next batch succeeds
      val eqUnf1  = EquipmentId("eq-unfreeze-not-started")
      val behUnf1 = new StubBehavior()
      val recUnf1 = new RecordingCallbacks()
      behUnf1.prepareHandler.set(_ => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("PREP_UNKNOWN"))))
      val host1 = spawnHost(eqUnf1, behUnf1, callbacks = recUnf1.toCallbacks)

      host1 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-u1"), node1, EquipmentAreaBatchId("eab-u1"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("PREP_UNKNOWN"), EquipmentState.Idle)
      val stuck1 = querySnapshot(host1)
      stuck1.executionState shouldBe EquipmentState.Idle
      stuck1.occupancyPhase shouldBe OccupancyPhase.Occupied
      stuck1.verificationRequired shouldBe true
      stuck1.heartbeatLost shouldBe false

      // Audit required (blank operatorId / blank reason rejected fail-closed)
      host1 ! ResolveVerificationCommand(VerificationResolution.ConfirmedNotStarted, opsAbortTok, "   ", "checked", reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, EquipmentHostRejectCodes.VerificationAuditRequired),
        EquipmentState.Idle
      )
      host1 ! ResolveVerificationCommand(VerificationResolution.ConfirmedNotStarted, opsAbortTok, "op-1", "", reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, EquipmentHostRejectCodes.VerificationAuditRequired),
        EquipmentState.Idle
      )

      // ConfirmedNotStarted releases occupancy directly to Available and notifies onCapacityReleased
      host1 ! ResolveVerificationCommand(VerificationResolution.ConfirmedNotStarted, opsAbortTok, "op-1", "chamber-verified-empty", reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      val unfrozen1 = querySnapshot(host1)
      unfrozen1.occupancyPhase shouldBe OccupancyPhase.Available
      unfrozen1.epochValid shouldBe false
      unfrozen1.keepAliveAlert shouldBe false
      unfrozen1.verificationRequired shouldBe false
      recUnf1.capacityReleases.asScala.toVector shouldBe Vector((eqUnf1, EquipmentAreaBatchId("eab-u1"), 1L))

      // Next batch Prepare now succeeds immediately
      behUnf1.prepareHandler.set(_ => Future.successful(Right(())))
      host1 ! PrepareCommand(woId, lot2, ProcessBatchId("pb-u2"), node1, EquipmentAreaBatchId("eab-u2"), "in2", tok2, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)

      // Cannot invoke ResolveVerification on healthy Running/Ready host
      host1 ! ResolveVerificationCommand(VerificationResolution.ConfirmedNotStarted, opsAbortTok, "op-1", "invalid", reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.HostNotInVerification}:${EquipmentState.Ready}:${OccupancyPhase.Occupied}"),
        EquipmentState.Ready
      )
      host1 ! ResolveVerificationCommand(VerificationResolution.ConfirmedStoppedAwaitingUnload, opsAbortTok, "op-1", "invalid", reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.HostNotInVerification}:${EquipmentState.Ready}:${OccupancyPhase.Occupied}"),
        EquipmentState.Ready
      )

      // 2. StartFailed (Harmless -> keepAliveAlert == false) -> (Idle, Occupied) -> ResolveVerification(ConfirmedStoppedAwaitingUnload) -> MaterialDeparted(false) -> Available
      val eqUnf2  = EquipmentId("eq-unfreeze-awaiting-unload")
      val behUnf2 = new StubBehavior()
      val recUnf2 = new RecordingCallbacks()
      behUnf2.startHandler.set((_, _) => Future.successful(Left(CoreRejectCodes.harmless("START_ABORTED"))))
      val host2 = spawnHost(eqUnf2, behUnf2, callbacks = recUnf2.toCallbacks)

      host2 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-u3"), node1, EquipmentAreaBatchId("eab-u3"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host2 ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.harmless("START_ABORTED"), EquipmentState.Idle)
      val sfHarmlessView = querySnapshot(host2)
      sfHarmlessView.occupancyPhase shouldBe OccupancyPhase.Occupied
      sfHarmlessView.keepAliveAlert shouldBe false
      sfHarmlessView.verificationRequired shouldBe true

      host2 ! ResolveVerificationCommand(VerificationResolution.ConfirmedStoppedAwaitingUnload, opsAbortTok, "op-2", "confirmed-stopped", reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      querySnapshot(host2).occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
      querySnapshot(host2).verificationRequired shouldBe false
      // StartFailed already emitted UncertainFault outbox entry -> ResolveVerification does not duplicate it
      recUnf2.deliveredOutbox.asScala.map(_.feedbackId).toVector shouldBe Vector(
        FeedbackId("fb-eq-unfreeze-awaiting-unload-eab-u3-e1-uncertain")
      )
      recUnf2.capacityReleases.asScala.toVector shouldBe Vector.empty

      host2 ! ReportMaterialDeparted(
        MaterialDeparted(eqUnf2, EquipmentAreaBatchId("eab-u3"), 1L, needsPostConditioning = false, baseTime.plusSeconds(15).toEpochMilli),
        depProbe.ref
      )
      depProbe.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, true)) => lc.phase shouldBe OccupancyPhase.Available
        case other                                             => fail(s"Expected Available after unfreeze departure, got $other")
      }
      recUnf2.capacityReleases.asScala.toVector shouldBe Vector((eqUnf2, EquipmentAreaBatchId("eab-u3"), 1L))

      // 3. ConfirmedStoppedAwaitingUnload from Running with heartbeatLost == true synthesizes UncertainFault outbox feedback (R-06)
      val eqUnf3  = EquipmentId("eq-unfreeze-hb-lost")
      val behUnf3 = new StubBehavior()
      val recUnf3 = new RecordingCallbacks()
      val host3   = spawnHost(eqUnf3, behUnf3, settings = defaultSettings(heartbeatTimeout = 80.millis), callbacks = recUnf3.toCallbacks)
      host3 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-u4"), node1, EquipmentAreaBatchId("eab-u4"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host3 ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      eventually(timeout(2.seconds)) {
        querySnapshot(host3).heartbeatLost shouldBe true
      }
      host3 ! ResolveVerificationCommand(VerificationResolution.ConfirmedStoppedAwaitingUnload, opsAbortTok, "op-3", "hb-lost-confirmed-stopped", reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      val afterHbResolve = querySnapshot(host3)
      afterHbResolve.occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
      afterHbResolve.keepAliveAlert shouldBe false
      afterHbResolve.pendingOutboxIds shouldBe Vector(FeedbackId("fb-eq-unfreeze-hb-lost-eab-u4-e1-uncertain"))
      recUnf3.deliveredOutbox.asScala.lastOption.map(_.completionKind) shouldBe Some(HostCompletionKind.UncertainFault)
      recUnf3.deliveredOutbox.asScala.lastOption.flatMap(_.uncertainReason) shouldBe Some("VERIFICATION_RESOLVED:hb-lost-confirmed-stopped")

      // 3b. Crash recovery in (Idle, Occupied) MUST deliver decoded frozenInput to onRecoveryCompleted (R-06)
      val eqIdleOccRec = EquipmentId("eq-idle-occupied-recovery")
      val behIo1       = new StubBehavior()
      behIo1.prepareHandler.set(_ => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("PREP_CRASH_HOLD"))))
      val hostIo1 = spawnHost(eqIdleOccRec, behIo1)
      hostIo1 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-io1"), node1, EquipmentAreaBatchId("eab-io1"), "frozen-idle-occ", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("PREP_CRASH_HOLD"), EquipmentState.Idle)
      testKit.stop(hostIo1)

      val behIo2 = new StubBehavior()
      spawnHost(eqIdleOccRec, behIo2)
      eventually(timeout(2.seconds)) {
        behIo2.recoveryContexts.asScala.toVector shouldBe Vector(
          RecoveryContext(EquipmentState.Idle, Some("frozen-idle-occ"), None)
        )
      }

      // 4. ConfirmedStoppedAwaitingUnload rejected while transitional hook IS active, accepted after crash recovery (!hasActiveHookFor)
      val eqUnf4  = EquipmentId("eq-unfreeze-transitional")
      val behUnf4 = new StubBehavior()
      behUnf4.prepareHandler.set(_ => Promise[Either[RejectCode, Unit]]().future)
      val host4 = spawnHost(eqUnf4, behUnf4)
      host4 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-u5"), node1, EquipmentAreaBatchId("eab-u5"), "in", tok1, testKit.createTestProbe[HostCommandReply]().ref)
      eventually {
        querySnapshot(host4).executionState shouldBe EquipmentState.Preparing
      }
      // While prepare hook is live, ResolveVerification is rejected
      host4 ! ResolveVerificationCommand(VerificationResolution.ConfirmedStoppedAwaitingUnload, opsAbortTok, "op-4", "too-early", reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        RejectCode(RejectDisposition.Harmless, s"${EquipmentHostRejectCodes.HostNotInVerification}:${EquipmentState.Preparing}:${OccupancyPhase.Occupied}"),
        EquipmentState.Preparing
      )
      // After crash in Preparing (!hasActiveHookFor), ResolveVerification(ConfirmedStoppedAwaitingUnload) succeeds and clears keepAliveAlert
      testKit.stop(host4)
      val host4Rec = spawnHost(eqUnf4, new StubBehavior())
      host4Rec ! ResolveVerificationCommand(VerificationResolution.ConfirmedStoppedAwaitingUnload, opsAbortTok, "op-4", "recovered-orphan-prep", reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      val afterCrashPrepResolve = querySnapshot(host4Rec)
      afterCrashPrepResolve.occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
      afterCrashPrepResolve.keepAliveAlert shouldBe false

      // Also verify ConfirmedStoppedAwaitingUnload clears keepAliveAlert == true from StartFailed(DangerousKeepAlive)
      val eqUnf5  = EquipmentId("eq-unfreeze-clear-alert")
      val behUnf5 = new StubBehavior()
      behUnf5.startHandler.set((_, _) => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("IGN_CRIT"))))
      val host5 = spawnHost(eqUnf5, behUnf5)
      host5 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-u6"), node1, EquipmentAreaBatchId("eab-u6"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host5 ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("IGN_CRIT"), EquipmentState.Idle)
      querySnapshot(host5).keepAliveAlert shouldBe true
      host5 ! ResolveVerificationCommand(VerificationResolution.ConfirmedStoppedAwaitingUnload, opsAbortTok, "op-5", "confirmed-cleared", reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      querySnapshot(host5).keepAliveAlert shouldBe false
      querySnapshot(host5).occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
    }

    "self-heal crash during Aborting on recovery and allow fresh AbortCommand if recovery hook fails" in {
      val cp    = ControlPlaneLedger()
      val tok1  = mintLotToken(cp, lot1)
      val reply = testKit.createTestProbe[HostCommandReply]()

      // Case 1: Crash in Aborting -> restart -> onRecoveryCompleted succeeds -> automatically re-drives abort() -> Idle + StoppedAwaitingUnload
      val eqCrashAb1 = EquipmentId("eq-crash-aborting-auto")
      val beh1       = new StubBehavior()
      val hungAbort  = Promise[Either[RejectCode, Unit]]()
      beh1.abortHandler.set(() => hungAbort.future)
      val host1 = spawnHost(eqCrashAb1, beh1)
      host1 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-ca1"), node1, EquipmentAreaBatchId("eab-ca1"), "payload-ca1", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host1 ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      val abortProbe1 = testKit.createTestProbe[HostCommandReply]()
      host1 ! AbortCommand(tok1, abortProbe1.ref)
      eventually {
        querySnapshot(host1).executionState shouldBe EquipmentState.Aborting
      }
      testKit.stop(host1)

      val beh2  = new StubBehavior()
      val rec2  = new RecordingCallbacks()
      val host2 = spawnHost(eqCrashAb1, beh2, callbacks = rec2.toCallbacks)
      eventually(timeout(2.seconds)) {
        beh2.recoveryContexts.asScala.toVector shouldBe Vector(
          RecoveryContext(EquipmentState.Aborting, Some("payload-ca1"), Some(ExternalTicketRef("ext-ticket-1")))
        )
        beh2.abortCalls.get() shouldBe 1
        val v = querySnapshot(host2)
        v.executionState shouldBe EquipmentState.Idle
        v.occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
        v.pendingOutboxIds shouldBe Vector(FeedbackId("fb-eq-crash-aborting-auto-eab-ca1-e1-abort"))
      }

      // Case 2: Crash in Aborting -> restart where onRecoveryCompleted fails -> fresh AbortCommand re-drives abort() instead of returning AlreadyApplied
      val eqCrashAb2 = EquipmentId("eq-crash-aborting-retry")
      val beh3       = new StubBehavior()
      beh3.abortHandler.set(() => Promise[Either[RejectCode, Unit]]().future)
      val host3 = spawnHost(eqCrashAb2, beh3)
      host3 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-ca2"), node1, EquipmentAreaBatchId("eab-ca2"), "payload-ca2", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host3 ! AbortCommand(tok1, testKit.createTestProbe[HostCommandReply]().ref)
      eventually {
        querySnapshot(host3).executionState shouldBe EquipmentState.Aborting
      }
      testKit.stop(host3)

      val beh4 = new StubBehavior()
      beh4.recoveryHandler.set(_ => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("REC_ABORT_HOLD"))))
      val rec4  = new RecordingCallbacks()
      val host4 = spawnHost(eqCrashAb2, beh4, callbacks = rec4.toCallbacks)
      eventually(timeout(2.seconds)) {
        rec4.keepAliveAlerts.asScala.toVector shouldBe Vector((eqCrashAb2, CoreRejectCodes.dangerousKeepAlive("REC_ABORT_HOLD")))
      }
      querySnapshot(host4).executionState shouldBe EquipmentState.Aborting
      beh4.abortCalls.get() shouldBe 0

      // Fresh AbortCommand re-invokes behavior.abort() and settles cleanly
      host4 ! AbortCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
      beh4.abortCalls.get() shouldBe 1
      querySnapshot(host4).occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
    }

    // @spec: PREP_PASSIVATING, PASS_IN_PROGRESS
    "prevent RequestPassivate vs PrepareCommand race and reject stale PassivateRetryTick/PassivateHookSettled on Occupied host" in {
      val cp    = ControlPlaneLedger()
      val tok1  = mintLotToken(cp, lot1)
      val reply = testKit.createTestProbe[HostCommandReply]()

      val eqRace      = EquipmentId("eq-passivate-race")
      val behRace     = new StubBehavior()
      val passPromise = Promise[Either[RejectCode, Unit]]()
      behRace.passivateHandler.set(() => passPromise.future)
      val host = spawnHost(eqRace, behRace)

      val passReply = testKit.createTestProbe[HostCommandReply]()
      host ! RequestPassivate(passReply.ref)
      eventually {
        behRace.passivateCalls.get() shouldBe 1
      }

      // While passivation is in flight, both PrepareCommand and duplicate RequestPassivate are rejected with HOST_PASSIVATION_IN_PROGRESS
      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-prace"), node1, EquipmentAreaBatchId("eab-prace"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.retryable(EquipmentHostRejectCodes.PassivationInProgress),
        EquipmentState.Idle
      )
      host ! RequestPassivate(reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.retryable(EquipmentHostRejectCodes.PassivationInProgress),
        EquipmentState.Idle
      )

      // While passivation is in flight (epoch 1), stale epoch 99 settled/retry MUST be dropped without stopping the host
      val stalePassProbe = testKit.createTestProbe[HostCommandReply]()
      host ! PassivateRetryTick[String, String](99L, 1, stalePassProbe.ref)
      host ! PassivateHookSettled[String, String](99L, 0, Right(()), stalePassProbe.ref)
      behRace.passivateCalls.get() shouldBe 1

      // Complete passivation with DangerousKeepAlive -> host stays alive, passivating flag cleared, Prepare now succeeds
      passPromise.success(Left(CoreRejectCodes.dangerousKeepAlive("VALVE_BUSY")))
      passReply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("VALVE_BUSY"), EquipmentState.Idle)

      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-prace"), node1, EquipmentAreaBatchId("eab-prace"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)

      // Late/raced PassivateRetryTick and PassivateHookSettled while Running + Occupied MUST be dropped and NEVER stop the host!
      val callsBefore = behRace.passivateCalls.get()
      host ! PassivateRetryTick[String, String](1L, 1, stalePassProbe.ref)
      host ! PassivateHookSettled[String, String](1L, 0, Right(()), stalePassProbe.ref)
      val stillRunning = querySnapshot(host)
      stillRunning.executionState shouldBe EquipmentState.Running
      stillRunning.occupancyPhase shouldBe OccupancyPhase.Occupied
      behRace.passivateCalls.get() shouldBe callsBefore
    }
  }
}

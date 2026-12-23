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
      transitionTimeout: Option[FiniteDuration] = None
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
        keepNSnapshots = 2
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

      val ok = EquipmentHostSettings.create(codecSettings, 2.seconds, 1.second, 50.millis, 0, Some(3.seconds), 10, 2)
      ok.toOption.get.passivateMaxRetries shouldBe 0
      ok.toOption.get.transitionTimeout shouldBe Some(3.seconds)
    }
  }

  "W2a1-T1 EquipmentHost[In] 10-state x 4-phase lifecycle, provenance anchors, and fencing" should {

    "execute full 10-state lifecycle with 3 physical moments, 5 provenance anchors, and Pause/Resume without rotation" in {
      val eqId     = EquipmentId("eq-full-lifecycle")
      val behavior = new StubBehavior()
      val rec      = new RecordingCallbacks()
      val nowRef   = new AtomicReference[Instant](baseTime)
      val host     = spawnHost(eqId, behavior, callbacks = rec.toCallbacks, clock = () => nowRef.get())

      val cp    = ControlPlaneLedger()
      val tok1  = mintLotToken(cp, lot1)
      val reply = testKit.createTestProbe[HostCommandReply]()

      // Idle -> Preparing -> Ready
      host ! PrepareCommand(woId, lot1, ProcessBatchId("pb-1"), node1, EquipmentAreaBatchId("eab-1"), "in-1", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)

      val afterPrepare = querySnapshot(host)
      afterPrepare.executionState shouldBe EquipmentState.Ready
      afterPrepare.occupancyPhase shouldBe OccupancyPhase.Occupied
      afterPrepare.taskRunEpoch shouldBe 1L
      afterPrepare.epochValid shouldBe true
      afterPrepare.activeStartGen shouldBe Some(TokenGenerations(1L, 1L, 1L, 1L))
      afterPrepare.provenanceAnchor shouldBe Some(
        EquipmentProvenanceAnchor(eqId, areaId, EquipmentAreaBatchId("eab-1"), baseTime.toEpochMilli, None)
      )

      // Ready -> Starting -> Running (persists ExternalTicketRef)
      host ! StartCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      querySnapshot(host).externalTicketRef shouldBe Some(ExternalTicketRef("ext-ticket-1"))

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
      querySnapshot(host).provenanceAnchor shouldBe Some(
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
      querySnapshot(hostG2).occupancyPhase shouldBe OccupancyPhase.Available

      behGate2.prepareHandler.set(_ => Future.successful(Left(CoreRejectCodes.harmless("BAD_PARAM"))))
      hostG2 ! PrepareCommand(woId, lot1, ProcessBatchId("pb-h"), node1, EquipmentAreaBatchId("eab-h"), "in", tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.harmless("BAD_PARAM"), EquipmentState.Idle)
      querySnapshot(hostG2).occupancyPhase shouldBe OccupancyPhase.Available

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
    }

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
      sfView.pendingOutboxIds shouldBe Vector(FeedbackId("fb-eq-start-fail-eab-sf-e1-uncertain"))
      recSf.deliveredOutbox.asScala.lastOption.map(_.completionKind) shouldBe Some(HostCompletionKind.UncertainFault)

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

      // Pause succeeds, then ResumeFailed (DangerousKeepAlive) stays Paused and raises alert
      behPr.pauseHandler.set(() => Future.successful(Right(())))
      hostPr ! PauseCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Paused)
      behPr.resumeHandler.set(() => Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("INTERLOCK_OPEN"))))
      hostPr ! ResumeCommand(tok1, reply.ref)
      reply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("INTERLOCK_OPEN"), EquipmentState.Paused)
      querySnapshot(hostPr).keepAliveAlert shouldBe true
      recPr.keepAliveAlerts.asScala.toVector shouldBe Vector((eqPr, CoreRejectCodes.dangerousKeepAlive("INTERLOCK_OPEN")))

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
        rec3.deliveredOutbox.asScala.map(_.feedbackId).toVector should contain(expectedFbId)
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
}

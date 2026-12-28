package net.imadz.monarch.persistence.controlplane

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand.GetControlPlaneSnapshot
import net.imadz.monarch.persistence.equipment._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import play.api.libs.json.Json

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.Future
import scala.concurrent.duration._

/** End-to-end tests for `/control/areas/{areaId}/{drain|resume}` and
  * `/control/areas/{areaId}/equipment/{equipmentId}/{pause|resume|graceful-stop|abort|resolve-verification|start}`
  * backed by real `ControlPlaneActor`, `EquipmentManager`, and `EquipmentHost` actors.
  */
final class ControlPlaneEquipmentRoutesSpec extends AnyWordSpec with Matchers with BeforeAndAfterAll with ScalaFutures {

  override implicit val patienceConfig: PatienceConfig = PatienceConfig(timeout = 5.seconds, interval = 25.millis)

  private val testConfig =
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.parseResources("equipment-reference.conf"))

  private val testKit = ActorTestKit("ControlPlaneEquipmentRoutesSpec", testConfig)
  private implicit val sys: ActorSystem[Nothing] = testKit.system

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private val baseTime = Instant.parse("2026-12-27T14:00:00Z")
  private val woId = WorkOrderId("wo-gw-1")
  private val lotId = LotId("lot-gw-1")
  private val origLot = OriginalLotId("orig-gw-1")
  private val nodeId = NodeId("node-gw-1")
  private val eq1 = EquipmentId("eq-gw-1")

  private val codecSettings = PayloadCodecSettings.create(4096).fold(e => fail(e.toString), identity)

  private final class WholeBatchCodec extends BoundedPayloadCodec[WholeBatchInput[String]](codecSettings) {
    override val codecTypeId: String = "gw.test.input"
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1

    override protected def encodePayload(value: WholeBatchInput[String]): Either[RejectCode, Array[Byte]] =
      Right(value.whole.getBytes(UTF_8))

    override protected def decodePayload(
        schemaVersion: Int,
        bytes: Array[Byte]
    ): Either[RejectCode, WholeBatchInput[String]] = {
      val s = new String(bytes, UTF_8)
      val m = BatchManifest(ProcessBatchId("pb-dec"), origLot, lotId, 10L, 100L, Vector.empty)
      Right(WholeBatchInput(s, m))
    }
  }

  private final class StringFeedbackCodec extends BoundedPayloadCodec[String](codecSettings) {
    override val codecTypeId: String = "gw.test.feedback"
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1

    override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] = Right(value.getBytes(UTF_8))
    override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
      Right(new String(bytes, UTF_8))
  }

  private final class StubGwBehavior(
      val prepareResult: AtomicReference[Either[RejectCode, Unit]] = new AtomicReference(Right(())),
      override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
  ) extends EquipmentBehavior[WholeBatchInput[String], String] {
    override def prepare(input: WholeBatchInput[String]): Future[Either[RejectCode, Unit]] =
      Future.successful(prepareResult.get())
    override def start(
        input: WholeBatchInput[String],
        report: Report
    ): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      Future.successful(Right(Some(ExternalTicketRef("ext-gw-1"))))
    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[WholeBatchInput[String]]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  private val authenticator: ControlPlaneAuthenticator = ControlPlaneAuthenticator.bearer {
    case "ro-token" => Some(AuthenticatedOperator("viewer-1", ControlPlaneRole.MonitorReadOnly))
    case "op-token" => Some(AuthenticatedOperator("ops-1", ControlPlaneRole.ControlOperator))
    case _ => None
  }

  private val opHeaders = Map("Authorization" -> "Bearer op-token")
  private val roHeaders = Map("Authorization" -> "Bearer ro-token")

  private final class Rig(
      val areaId: AreaId,
      val cp: ActorRef[ControlPlaneCommand],
      val mgr: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]],
      val host: ActorRef[EquipmentHostCommand[WholeBatchInput[String], String]],
      val behavior: StubGwBehavior,
      val routes: ControlPlaneHttpRoutes,
      val signer: TokenProofSigner,
      val verifier: TokenProofVerifier
  )

  private def spawnRig(opsTtl: Option[FiniteDuration] = Some(60.seconds)): Rig = {
    val suffix = UUID.randomUUID().toString.take(8)
    val areaId = AreaId(s"area-gw-$suffix")
    val (sgn, pub) = JcaAsymmetricProof.generateEcdsaP256(s"cp-$suffix", "k1").fold(e => fail(e.toString), identity)
    val verifier = new KeyRingProofVerifier(s"cp-$suffix", Vector(pub))
    val cpSettings = ControlPlaneSettings
      .create(
        rotationStuckThreshold = 30.seconds,
        rotationEscalateThreshold = 5.minutes,
        rotationResignInterval = 10.seconds,
        genProofTtl = 10.minutes,
        breakpointRemindThreshold = 15.minutes,
        breakpointEscalateThreshold = 60.minutes,
        maxExcludedAreas = 1,
        maxTokenAuditRetained = 64,
        snapshotEvery = 50,
        keepNSnapshots = 2
      )
      .fold(e => fail(e.toString), s => s)
    val cp = testKit.spawn(ControlPlaneActor(s"cp-$suffix", sgn, cpSettings, clock = () => baseTime))

    val mgrCap = Capacity.create(100L, 10000L, 50L, 2).fold(e => fail(e.toString), identity)
    val mgrSettings = EquipmentManagerSettings
      .create(mgrCap, GroupingPolicy.WithinWorkOrder(), 0, 5.seconds, 5.seconds, 50, 2)
      .fold(e => fail(e.toString), identity)
    val mgr = testKit.spawn(
      EquipmentManager[WholeBatchInput[String], String](areaId, mgrSettings, verifier, clock = () => baseTime)
    )

    val hostSettings = EquipmentHostSettings
      .create(codecSettings, 30.seconds, 30.seconds, 100.millis, 1, None, 50, 2)
      .fold(e => fail(e.toString), identity)
    val behavior = new StubGwBehavior()
    val host = testKit.spawn(
      EquipmentHost[WholeBatchInput[String], String](
        equipmentId = eq1,
        areaId = areaId,
        behavior = behavior,
        inputCodec = new WholeBatchCodec(),
        rawFeedbackCodec = new StringFeedbackCodec(),
        proofVerifier = verifier,
        settings = hostSettings,
        clock = () => baseTime
      )
    )
    val regHostProbe = testKit.createTestProbe[EquipmentManagerView]()
    mgr ! EquipmentManagerCommand.RegisterActiveHostCommand(eq1, host, regHostProbe.ref)
    regHostProbe.receiveMessage()

    val gw = EquipmentControlGateway.actorBacked(
      areaManagers = Map(areaId -> mgr),
      hosts = Map((areaId, eq1) -> host),
      askTimeout = 3.seconds
    )
    val routes = new ControlPlaneHttpRoutes(
      controlPlaneId = s"cp-$suffix",
      controlPlane = cp,
      authenticator = authenticator,
      askTimeout = 3.seconds,
      lotGateway = LotControlGateway.Unavailable,
      equipmentGateway = gw,
      opsTokenTtl = opsTtl,
      clock = () => baseTime
    )
    new Rig(areaId, cp, mgr, host, behavior, routes, sgn, verifier)
  }

  private def makeReg(areaId: AreaId, pbId: String, items: Long): AreaBatchRegistration[WholeBatchInput[String]] = {
    val pid = ProcessBatchId(pbId)
    val man = BatchManifest(pid, origLot, lotId, items, items * 10L, Vector.empty)
    val in = WholeBatchInput(s"p-$pbId", man)
    val pb = ProcessBatch[WholeBatchInput[String], String](pid, woId, origLot, lotId, areaId, in)
    AreaBatchRegistration(pb, items * 64L, GroupKey("g-1"))
  }

  private def prepareAndStartHost(rig: Rig, pbId: String, eabId: String): Unit = {
    val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
    rig.cp ! ControlPlaneCommand.IssueTokenCommand(
      LotTokenScope(woId, lotId, Some(rig.areaId)),
      baseTime.plusSeconds(300L),
      ControlActorContext("ops-1", ControlPlaneRole.ControlOperator, "prepare-start"),
      tokProbe.ref
    )
    val token = tokProbe.receiveMessage().fold(e => fail(e.toString), _.token)
    val man = BatchManifest(ProcessBatchId(pbId), origLot, lotId, 10L, 100L, Vector.empty)
    val in = WholeBatchInput("payload-live", man)
    val rp = testKit.createTestProbe[HostCommandReply]()
    rig.host ! EquipmentHostCommand.PrepareCommand(
      woId,
      lotId,
      ProcessBatchId(pbId),
      nodeId,
      EquipmentAreaBatchId(eabId),
      in,
      token,
      rp.ref
    )
    rp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
    rig.host ! EquipmentHostCommand.StartCommand(token, rp.ref)
    rp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
  }

  "ControlPlaneHttpRoutes area maintenance endpoints" should {
    "enforce RBAC, audit, natural drain of queued batches to safeForPatch, crash persistence, and rotation orthogonality" in {
      val rig = spawnRig()

      // Queue one batch BEFORE draining
      val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      rig.mgr ! EquipmentManagerCommand.RegisterBatchCommand(makeReg(rig.areaId, "pb-before", 10L), eq1, regProbe.ref)
      regProbe.receiveMessage() match {
        case Right(v) => v.usedItems shouldBe 10L
        case Left(e) => fail(s"Unexpected reject: $e")
      }

      // MonitorReadOnly rejected 403; blank reason rejected 400; unknown area rejected 404
      val roResp = rig.routes
        .handle(
          ControlHttpRequest("POST", s"/control/areas/${rig.areaId.value}/drain", roHeaders, """{"reason":"patch"}""")
        )
        .futureValue
      roResp.status shouldBe 403
      (Json.parse(roResp.body) \ "error").as[String] shouldBe CoreRejectCodes.ControlPermissionDenied

      val noReasonResp = rig.routes
        .handle(
          ControlHttpRequest("POST", s"/control/areas/${rig.areaId.value}/drain", opHeaders, """{"reason":"  "}""")
        )
        .futureValue
      noReasonResp.status shouldBe 400
      (Json.parse(noReasonResp.body) \ "error").as[String] shouldBe CoreRejectCodes.ControlAuditRequired

      val unknownAreaResp = rig.routes
        .handle(ControlHttpRequest("POST", "/control/areas/area-missing/drain", opHeaders, """{"reason":"patch"}"""))
        .futureValue
      unknownAreaResp.status shouldBe 404
      (Json.parse(unknownAreaResp.body) \ "error").as[String] shouldBe EquipmentControlRejectCodes.AreaNotFound

      // Authorized drain -> Draining, safeForPatch=false (10 items queued)
      val drainResp = rig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig.areaId.value}/drain",
            opHeaders,
            """{"reason":"planned-patch"}"""
          )
        )
        .futureValue
      drainResp.status shouldBe 200
      val drainJs = Json.parse(drainResp.body)
      (drainJs \ "maintenanceMode").as[String] shouldBe "Draining"
      (drainJs \ "safeForPatch").as[Boolean] shouldBe false
      (drainJs \ "usedItems").as[Long] shouldBe 10L

      // New RegisterBatch rejected AREA_MAINTENANCE_DRAINING while already-queued batch still drains via PullBatch!
      rig.mgr ! EquipmentManagerCommand.RegisterBatchCommand(makeReg(rig.areaId, "pb-after", 5L), eq1, regProbe.ref)
      regProbe.receiveMessage() shouldBe Left(
        CoreRejectCodes.harmless(EquipmentManagerRejectCodes.AreaMaintenanceDraining)
      )

      val pullProbe = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      rig.mgr ! EquipmentManagerCommand.PullBatchCommand(eq1, grouped = false, customBuilder = None, pullProbe.ref)
      val pulled = pullProbe.receiveMessage().fold(e => fail(e.toString), identity)
      pulled.batches.map(_.processBatchId) shouldBe Vector(ProcessBatchId("pb-before"))

      rig.mgr ! EquipmentManagerCommand.ReleaseCapacityCommand(
        pulled.equipmentAreaBatchId,
        reconcileUnstarted = false,
        regProbe.ref
      )
      val drainedView = regProbe.receiveMessage().fold(e => fail(e.toString), identity)
      drainedView.safeForPatch shouldBe true
      drainedView.usedItems shouldBe 0L

      // Orthogonal rotation fence: ExcludedAwaitingSync + Draining -> SyncAreaGeneration lifts ExcludedAwaitingSync
      // WITHOUT un-draining maintenanceMode, and crash-restart preserves Draining + audit fields!
      val exProbe = testKit.createTestProbe[EquipmentManagerView]()
      rig.mgr ! EquipmentManagerCommand.MarkExcludedAwaitingSyncCommand(exProbe.ref)
      exProbe.receiveMessage().admissionMode shouldBe AreaAdmissionMode.ExcludedAwaitingSync

      val syncCmd = ControlPlaneLedger()
        .initiateRotation(
          RotationScope.AreaScope(rig.areaId),
          Set(rig.areaId),
          rig.signer,
          baseTime,
          jumpTo = Some(2L)
        )
        .fold(e => fail(e.toString), _.command)
      val syncProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      rig.mgr ! EquipmentManagerCommand.SyncAreaGenerationCommand(syncCmd, syncProbe.ref)
      syncProbe.receiveMessage() match {
        case Right(ack) => ack.newGeneration shouldBe 2L
        case Left(e) => fail(s"Expected SyncAreaGeneration success, got $e")
      }

      val afterSyncProbe = testKit.createTestProbe[EquipmentManagerView]()
      rig.mgr ! EquipmentManagerCommand.GetManagerSnapshot(afterSyncProbe.ref)
      val afterSync = afterSyncProbe.receiveMessage()
      afterSync.admissionMode shouldBe AreaAdmissionMode.Open
      afterSync.maintenanceMode shouldBe AreaMaintenanceMode.Draining
      afterSync.maintenanceOperatorId shouldBe Some("ops-1")
      afterSync.maintenanceReason shouldBe Some("planned-patch")

      // Real crash-restart of EquipmentManager while Draining -> durable recovery preserves Draining + audit fields!
      testKit.stop(rig.mgr)
      val mgrCap = Capacity.create(100L, 10000L, 50L, 2).fold(e => fail(e.toString), c => c)
      val mgrSettings = EquipmentManagerSettings
        .create(mgrCap, GroupingPolicy.WithinWorkOrder(), 0, 5.seconds, 5.seconds, 50, 2)
        .fold(e => fail(e.toString), s => s)
      val recoveredMgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          rig.areaId,
          mgrSettings,
          rig.verifier,
          clock = () => baseTime
        )
      )
      recoveredMgr ! EquipmentManagerCommand.GetManagerSnapshot(afterSyncProbe.ref)
      val recoveredView = afterSyncProbe.receiveMessage()
      recoveredView.maintenanceMode shouldBe AreaMaintenanceMode.Draining
      recoveredView.maintenanceOperatorId shouldBe Some("ops-1")
      recoveredView.maintenanceReason shouldBe Some("planned-patch")
      recoveredView.safeForPatch shouldBe true

      // Orthogonal check in the opposite direction: ExcludedAwaitingSync + Draining -> ResumeArea keeps ExcludedAwaitingSync!
      recoveredMgr ! EquipmentManagerCommand.MarkExcludedAwaitingSyncCommand(exProbe.ref)
      exProbe.receiveMessage().admissionMode shouldBe AreaAdmissionMode.ExcludedAwaitingSync

      val recoveredGw = EquipmentControlGateway.actorBacked(
        areaManagers = Map(rig.areaId -> recoveredMgr),
        hosts = Map((rig.areaId, eq1) -> rig.host),
        askTimeout = 3.seconds
      )
      val recoveredRoutes = new ControlPlaneHttpRoutes(
        controlPlaneId = s"cp-rec-${rig.areaId.value}",
        controlPlane = rig.cp,
        authenticator = authenticator,
        askTimeout = 3.seconds,
        lotGateway = LotControlGateway.Unavailable,
        equipmentGateway = recoveredGw,
        opsTokenTtl = Some(60.seconds),
        clock = () => baseTime
      )
      val resumeResp = recoveredRoutes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig.areaId.value}/resume",
            opHeaders,
            """{"reason":"patch-done"}"""
          )
        )
        .futureValue
      resumeResp.status shouldBe 200
      (Json.parse(resumeResp.body) \ "maintenanceMode").as[String] shouldBe "Normal"

      val snapP = testKit.createTestProbe[EquipmentManagerView]()
      recoveredMgr ! EquipmentManagerCommand.GetManagerSnapshot(snapP.ref)
      val afterResume = snapP.receiveMessage()
      afterResume.maintenanceMode shouldBe AreaMaintenanceMode.Normal
      afterResume.admissionMode shouldBe AreaAdmissionMode.ExcludedAwaitingSync
    }
  }

  "ControlPlaneHttpRoutes single-equipment lifecycle endpoints" should {
    "forbid /start, fail closed without opsTokenTtl, and execute Pause -> Resume -> GracefulStop -> Abort -> ResolveVerification with zero raw token exposure" in {
      val noTtlRig = spawnRig(opsTtl = None)
      val startResp = noTtlRig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${noTtlRig.areaId.value}/equipment/${eq1.value}/start",
            opHeaders,
            """{"reason":"try"}"""
          )
        )
        .futureValue
      startResp.status shouldBe 403
      (Json.parse(startResp.body) \ "error").as[String] shouldBe EquipmentControlRejectCodes.EquipmentStartForbidden

      val noTtlPause = noTtlRig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${noTtlRig.areaId.value}/equipment/${eq1.value}/pause",
            opHeaders,
            """{"reason":"try"}"""
          )
        )
        .futureValue
      noTtlPause.status shouldBe 400
      (Json.parse(noTtlPause.body) \ "error").as[String] shouldBe EquipmentControlRejectCodes.OpsTokenTtlNotConfigured

      val rig = spawnRig(opsTtl = Some(60.seconds))
      prepareAndStartHost(rig, "pb-live-1", "eab-live-1")

      // 1. Pause (AreaOpsTokenScope issued internally, audited in ControlPlaneActor, fingerprint-only response)
      val pauseResp = rig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig.areaId.value}/equipment/${eq1.value}/pause",
            opHeaders,
            """{"reason":"inspect-unit"}"""
          )
        )
        .futureValue
      pauseResp.status shouldBe 200
      val pauseJs = Json.parse(pauseResp.body)
      (pauseJs \ "executionState").as[String] shouldBe "Paused"
      val fp = (pauseJs \ "tokenFingerprintSha256").as[String]
      fp.length shouldBe 64
      pauseResp.body.contains("signature") shouldBe false

      // 2. Resume (resolves active task LotTokenScope internally since Resume.isAdvance == true!)
      val resumeResp = rig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig.areaId.value}/equipment/${eq1.value}/resume",
            opHeaders,
            """{"reason":"resume-unit"}"""
          )
        )
        .futureValue
      resumeResp.status shouldBe 200
      (Json.parse(resumeResp.body) \ "executionState").as[String] shouldBe "Running"

      // 3. GracefulStop -> Idle (StoppedAwaitingUnload)
      val stopResp = rig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig.areaId.value}/equipment/${eq1.value}/graceful-stop",
            opHeaders,
            """{"reason":"stop-for-patch"}"""
          )
        )
        .futureValue
      stopResp.status shouldBe 200
      (Json.parse(stopResp.body) \ "executionState").as[String] shouldBe "Idle"

      // Verify audits were persisted in ControlPlaneActor
      val cpSnapP = testKit.createTestProbe[ControlPlaneView]()
      rig.cp ! GetControlPlaneSnapshot(cpSnapP.ref)
      val audits = cpSnapP.receiveMessage().recentTokenAudits
      audits.exists(_.reason == "inspect-unit") shouldBe true
      audits.exists(_.reason == "resume-unit") shouldBe true
      audits.exists(_.reason == "stop-for-patch") shouldBe true

      // 4. Abort + ResolveVerification on fresh rig
      val rig2 = spawnRig(opsTtl = Some(60.seconds))
      prepareAndStartHost(rig2, "pb-live-2", "eab-live-2")
      val abortResp = rig2.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig2.areaId.value}/equipment/${eq1.value}/abort",
            opHeaders,
            """{"reason":"emergency-stop"}"""
          )
        )
        .futureValue
      abortResp.status shouldBe 200
      (Json.parse(abortResp.body) \ "executionState").as[String] shouldBe "Idle"

      // Put fresh rig3 into (Idle, Occupied) verification hold via DangerousKeepAlive prepare reject
      val rig3 = spawnRig(opsTtl = Some(60.seconds))
      rig3.behavior.prepareResult.set(Left(CoreRejectCodes.dangerousKeepAlive("UNCERTAIN_PREP")))
      val tokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      rig3.cp ! ControlPlaneCommand.IssueTokenCommand(
        LotTokenScope(woId, lotId, Some(rig3.areaId)),
        baseTime.plusSeconds(300L),
        ControlActorContext("ops-1", ControlPlaneRole.ControlOperator, "prep-hold"),
        tokP.ref
      )
      val tok3 = tokP.receiveMessage().fold(e => fail(e.toString), _.token)
      val rp3 = testKit.createTestProbe[HostCommandReply]()
      rig3.host ! EquipmentHostCommand.PrepareCommand(
        woId,
        lotId,
        ProcessBatchId("pb-verif"),
        nodeId,
        EquipmentAreaBatchId("eab-verif"),
        WholeBatchInput("v", BatchManifest(ProcessBatchId("pb-verif"), origLot, lotId, 5L, 50L, Vector.empty)),
        tok3,
        rp3.ref
      )
      rp3.receiveMessage() match {
        case HostCommandReply.Rejected(_, EquipmentState.Idle) => ()
        case other => fail(s"Expected Rejected(Idle), got $other")
      }

      val badRes = rig3.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig3.areaId.value}/equipment/${eq1.value}/resolve-verification",
            opHeaders,
            """{"resolution":"Bogus","reason":"check"}"""
          )
        )
        .futureValue
      badRes.status shouldBe 400
      (Json.parse(badRes.body) \ "error").as[String] shouldBe EquipmentControlRejectCodes.InvalidVerificationResolution

      val okRes = rig3.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig3.areaId.value}/equipment/${eq1.value}/resolve-verification",
            opHeaders,
            """{"resolution":"ConfirmedNotStarted","reason":"visually-verified-empty"}"""
          )
        )
        .futureValue
      okRes.status shouldBe 200
      (Json.parse(okRes.body) \ "executionState").as[String] shouldBe "Idle"

      val hostSnap = testKit.createTestProbe[EquipmentHostView]()
      rig3.host ! EquipmentHostCommand.GetHostSnapshot(hostSnap.ref)
      hostSnap.receiveMessage().occupancyPhase shouldBe OccupancyPhase.Available
    }

    "reject unknown equipment host/area with 404 without minting phantom tokens, enforce RBAC before /start forbid, validate opsTokenTtl bounds, reject malformed paths, and handle Unavailable gateway fail-closed" in {
      val rig = spawnRig()
      val cpSnapP = testKit.createTestProbe[ControlPlaneView]()
      rig.cp ! GetControlPlaneSnapshot(cpSnapP.ref)
      val auditBefore = cpSnapP.receiveMessage().recentTokenAudits.size

      // Unknown equipment host on Pause (AreaOpsTokenScope) -> 404 and ZERO phantom TokenIssuedAudit!
      val unknownEq = rig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig.areaId.value}/equipment/eq-missing/pause",
            opHeaders,
            """{"reason":"test"}"""
          )
        )
        .futureValue
      unknownEq.status shouldBe 404
      (Json.parse(unknownEq.body) \ "error").as[String] shouldBe EquipmentManagerRejectCodes.UnknownEquipmentHost

      // Unknown area on Pause and on Resume -> 404 AREA_NOT_FOUND and ZERO phantom TokenIssuedAudit!
      val unknownAreaPause = rig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/area-missing/equipment/${eq1.value}/pause",
            opHeaders,
            """{"reason":"test"}"""
          )
        )
        .futureValue
      unknownAreaPause.status shouldBe 404
      (Json.parse(unknownAreaPause.body) \ "error").as[String] shouldBe EquipmentControlRejectCodes.AreaNotFound

      val unknownAreaResume = rig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/area-missing/equipment/${eq1.value}/resume",
            opHeaders,
            """{"reason":"test"}"""
          )
        )
        .futureValue
      unknownAreaResume.status shouldBe 404
      (Json.parse(unknownAreaResume.body) \ "error").as[String] shouldBe EquipmentControlRejectCodes.AreaNotFound

      // MonitorReadOnly calling /start gets 403 CONTROL_PERMISSION_DENIED (RBAC checked before UI_EQUIPMENT_START_FORBIDDEN)
      val roStart = rig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig.areaId.value}/equipment/${eq1.value}/start",
            roHeaders,
            """{"reason":"try"}"""
          )
        )
        .futureValue
      roStart.status shouldBe 403
      (Json.parse(roStart.body) \ "error").as[String] shouldBe CoreRejectCodes.ControlPermissionDenied

      // Malformed/blank/multi-slash paths -> 404 NOT_FOUND
      val blankArea = rig.routes
        .handle(ControlHttpRequest("POST", "/control/areas//drain", opHeaders, """{"reason":"x"}"""))
        .futureValue
      blankArea.status shouldBe 404
      val extraSegArea = rig.routes
        .handle(ControlHttpRequest("POST", "/control/areas/a1/extra/drain", opHeaders, """{"reason":"x"}"""))
        .futureValue
      extraSegArea.status shouldBe 404
      val blankEq = rig.routes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig.areaId.value}/equipment/   /pause",
            opHeaders,
            """{"reason":"x"}"""
          )
        )
        .futureValue
      blankEq.status shouldBe 404

      // ControlPlaneHttpConfig.create enforces 1ms <= opsTokenTtl <= AreaOpsTokenScope.HardMaxTtl
      ControlPlaneHttpConfig
        .create("127.0.0.1", 0, 3.seconds, 65536, 4, 32, opsTokenTtl = Some(20.minutes))
        .left
        .map(_.businessCode) shouldBe Left(s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:opsTokenTtl")
      ControlPlaneHttpConfig
        .create("127.0.0.1", 0, 3.seconds, 65536, 4, 32, opsTokenTtl = Some(500.microseconds))
        .left
        .map(_.businessCode) shouldBe Left(s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:opsTokenTtl")
      ControlPlaneHttpConfig
        .create("127.0.0.1", 0, 3.seconds, 65536, 4, 32, opsTokenTtl = Some(AreaOpsTokenScope.HardMaxTtl))
        .map(_.opsTokenTtl) shouldBe Right(Some(AreaOpsTokenScope.HardMaxTtl))

      // Unavailable gateway rejects drain & pause fail-closed without minting phantom tokens
      val unavailableRoutes = new ControlPlaneHttpRoutes(
        controlPlaneId = "cp-unavail",
        controlPlane = rig.cp,
        authenticator = authenticator,
        askTimeout = 3.seconds,
        opsTokenTtl = Some(60.seconds),
        clock = () => baseTime
      )
      val drainUnavail = unavailableRoutes
        .handle(
          ControlHttpRequest("POST", s"/control/areas/${rig.areaId.value}/drain", opHeaders, """{"reason":"test"}""")
        )
        .futureValue
      drainUnavail.status shouldBe 400
      (Json.parse(drainUnavail.body) \ "error").as[String] shouldBe CoreRejectCodes.InvalidState

      val pauseUnavail = unavailableRoutes
        .handle(
          ControlHttpRequest(
            "POST",
            s"/control/areas/${rig.areaId.value}/equipment/${eq1.value}/pause",
            opHeaders,
            """{"reason":"test"}"""
          )
        )
        .futureValue
      pauseUnavail.status shouldBe 400
      (Json.parse(pauseUnavail.body) \ "error").as[String] shouldBe CoreRejectCodes.InvalidState

      rig.cp ! GetControlPlaneSnapshot(cpSnapP.ref)
      cpSnapP.receiveMessage().recentTokenAudits.size shouldBe auditBefore
    }
  }
}

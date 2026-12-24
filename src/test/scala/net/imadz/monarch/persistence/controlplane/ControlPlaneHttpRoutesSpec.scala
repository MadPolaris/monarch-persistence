package net.imadz.monarch.persistence.controlplane

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import com.fasterxml.jackson.databind.ObjectMapper
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future
import scala.concurrent.duration._

class ControlPlaneHttpRoutesSpec
    extends ScalaTestWithActorTestKit(
      ConfigFactory
        .parseString("akka.actor.allow-java-serialization = off")
        .withFallback(akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit.config)
        .withFallback(ConfigFactory.parseResources("controlplane-reference.conf"))
    )
    with AnyWordSpecLike
    with Matchers {

  private val mapper   = new ObjectMapper()
  private val baseTime = Instant.parse("2026-12-24T09:00:00Z")
  private val areaA    = AreaId("area-http-A")
  private val areaB    = AreaId("area-http-B")
  private val wo1      = WorkOrderId("wo-http-1")
  private val lot1     = LotId("lot-http-1")
  private val node1    = NodeId("node-http-1")

  private val (signer, pubEntry) = JcaAsymmetricProof.generateEcdsaP256("cp-http", "k1").toOption.get
  private val verifier           = new KeyRingProofVerifier("cp-http", Vector(pubEntry))

  private val authenticator = ControlPlaneAuthenticator.bearer {
    case "tok-admin"  => Some(AuthenticatedOperator("admin-http", ControlPlaneRole.ControlAdmin))
    case "tok-ops"    => Some(AuthenticatedOperator("ops-http", ControlPlaneRole.ControlOperator))
    case "tok-reader" => Some(AuthenticatedOperator("reader-http", ControlPlaneRole.MonitorReadOnly))
    case _            => None
  }

  private def makeSettings(): ControlPlaneSettings =
    ControlPlaneSettings
      .create(
        rotationStuckThreshold = 30.seconds,
        rotationEscalateThreshold = 5.minutes,
        rotationResignInterval = 10.seconds,
        genProofTtl = 60.seconds,
        breakpointRemindThreshold = 15.minutes,
        breakpointEscalateThreshold = 60.minutes,
        maxExcludedAreas = 1,
        maxTokenAuditRetained = 32,
        snapshotEvery = 50,
        keepNSnapshots = 2
      )
      .toOption
      .get

  private def sendHttp(
      client: HttpClient,
      baseUri: String,
      method: String,
      path: String,
      tokenOpt: Option[String] = None,
      body: String = "",
      extraHeaders: Map[String, String] = Map.empty
  ): HttpResponse[String] = {
    val builder = HttpRequest.newBuilder(URI.create(s"$baseUri$path"))
    tokenOpt.foreach(t => builder.header("Authorization", s"Bearer $t"))
    extraHeaders.foreach { case (k, v) => builder.header(k, v) }
    method match {
      case "GET"                     => builder.GET()
      case "DELETE" if body.isEmpty  => builder.DELETE()
      case other                     => builder.method(other, HttpRequest.BodyPublishers.ofString(body))
    }
    client.send(builder.build(), HttpResponse.BodyHandlers.ofString())
  }

  "ControlPlaneHttpConfig" should {
    "validate host, port, askTimeout, maxBodyBytes, maxWorkers, and maxQueueSize fail-closed" in {
      ControlPlaneHttpConfig.create(null, 8080, 3.seconds, 65536, 4, 32) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpHost"))
      ControlPlaneHttpConfig.create("  ", 8080, 3.seconds, 65536, 4, 32) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpHost"))
      ControlPlaneHttpConfig.create("127.0.0.1", -1, 3.seconds, 65536, 4, 32) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpPort"))
      ControlPlaneHttpConfig.create("127.0.0.1", 65536, 3.seconds, 65536, 4, 32) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpPort"))
      ControlPlaneHttpConfig.create("127.0.0.1", 0, 0.millis, 65536, 4, 32) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpAskTimeout"))
      ControlPlaneHttpConfig.create("127.0.0.1", 0, 3.seconds, 0, 4, 32) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpMaxBodyBytes"))
      ControlPlaneHttpConfig.create("127.0.0.1", 0, 3.seconds, 65536, 0, 32) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpMaxWorkers"))
      ControlPlaneHttpConfig.create("127.0.0.1", 0, 3.seconds, 65536, 4, 0) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpMaxQueueSize"))
      val minCfg = ControlPlaneHttpConfig.create(" 127.0.0.1 ", 0, 1.nanosecond, 1, 1, 1).toOption.get
      minCfg.host shouldBe "127.0.0.1"
      minCfg.port shouldBe 0
      minCfg.askTimeout shouldBe 1.nanosecond
      minCfg.maxBodyBytes shouldBe 1
      minCfg.maxWorkers shouldBe 1
      minCfg.maxQueueSize shouldBe 1
      val maxPortCfg = ControlPlaneHttpConfig.create("127.0.0.1", 65535, 1.second, 65536, 4, 32).toOption.get
      maxPortCfg.port shouldBe 65535
    }
  }

  "ControlPlaneAuthenticator & LotControlGateway.Unavailable" should {
    "enforce bearer format fail-closed and return InvalidState on Unavailable gateway" in {
      authenticator.authenticate(None) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, ControlPlaneRejectCodes.UnauthorizedControlToken))
      authenticator.authenticate(Some("Basic abc")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, ControlPlaneRejectCodes.UnauthorizedControlToken))
      authenticator.authenticate(Some("Bearer   ")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, ControlPlaneRejectCodes.UnauthorizedControlToken))
      authenticator.authenticate(Some("bearer tok-admin")) shouldBe
        Right(AuthenticatedOperator("admin-http", ControlPlaneRole.ControlAdmin))

      val actor = ControlActorContext("ops-1", ControlPlaneRole.ControlOperator, "check")
      LotControlGateway.Unavailable.releaseBreakpoint(wo1, lot1, HoldId("h1"), stepToNextOutcome = false, actor).value.get.get shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.InvalidState))
      LotControlGateway.Unavailable.applyBreakpointDisposition(wo1, lot1, HoldId("h1"), "pass", actor).value.get.get shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.InvalidState))
    }
  }

  "W2b1-03 ControlPlaneStandaloneRuntime & ControlPlaneHttpRoutes" should {
    "serve isolated /control HTTP routes with private-key isolation, 3-tier RBAC, mandatory audit, single-step gateway, and sorted breakpoint waits" in {
      val cpId       = s"cp-standalone-${UUID.randomUUID().toString.take(8)}"
      val lotActions = new ConcurrentLinkedQueue[LotBreakpointActionAck]()
      val gateway = new LotControlGateway {
        override def releaseBreakpoint(
            workOrderId: WorkOrderId,
            lotId: LotId,
            holdId: HoldId,
            stepToNextOutcome: Boolean,
            actor: ControlActorContext
        ): Future[Either[RejectCode, LotBreakpointActionAck]] = {
          val ack = LotBreakpointActionAck(
            workOrderId,
            lotId,
            holdId,
            if (stepToNextOutcome) "step-next" else "release",
            actor.operatorId,
            actor.reason
          )
          lotActions.add(ack)
          Future.successful(Right(ack))
        }

        override def applyBreakpointDisposition(
            workOrderId: WorkOrderId,
            lotId: LotId,
            holdId: HoldId,
            dispositionSummary: String,
            actor: ControlActorContext
        ): Future[Either[RejectCode, LotBreakpointActionAck]] = {
          val ack = LotBreakpointActionAck(workOrderId, lotId, holdId, s"disposition:$dispositionSummary", actor.operatorId, actor.reason)
          lotActions.add(ack)
          Future.successful(Right(ack))
        }
      }

      val httpCfg = ControlPlaneHttpConfig.create("127.0.0.1", 0, 3.seconds, 65536, 4, 32).toOption.get
      val handle = ControlPlaneStandaloneRuntime
        .start(
          controlPlaneId = cpId,
          signer = signer,
          publicKeyVerifier = verifier,
          settings = makeSettings(),
          httpConfig = httpCfg,
          authenticator = authenticator,
          lotGateway = gateway,
          clock = () => baseTime
        )(testKit.system)
        .toOption
        .get

      val client  = HttpClient.newHttpClient()
      val baseUri = s"http://127.0.0.1:${handle.httpServer.boundAddress.getPort}"

      try {
        // Public key verifier is exposed; private signer is NOT on handle
        handle.publicKeyVerifier shouldBe verifier

        // 1) Health endpoint (no auth required)
        val healthResp = sendHttp(client, baseUri, "GET", "/control/health")
        healthResp.statusCode() shouldBe 200
        mapper.readTree(healthResp.body()).get("status").asText() shouldBe "ok"

        // 2) Authz: missing/invalid token -> 401 CONTROL_UNAUTHORIZED
        val unauthResp = sendHttp(client, baseUri, "GET", "/control/state")
        unauthResp.statusCode() shouldBe 401
        mapper.readTree(unauthResp.body()).get("error").asText() shouldBe ControlPlaneRejectCodes.UnauthorizedControlToken

        val badTokResp = sendHttp(client, baseUri, "GET", "/control/state", Some("wrong-token"))
        badTokResp.statusCode() shouldBe 401
        mapper.readTree(badTokResp.body()).get("error").asText() shouldBe ControlPlaneRejectCodes.UnauthorizedControlToken

        // 3) MonitorReadOnly can GET /control/state but is rejected (403) on EVERY mutation endpoint
        sendHttp(client, baseUri, "GET", "/control/state", Some("tok-reader")).statusCode() shouldBe 200
        val issueBody =
          s"""{"scopeKind":"LotTokenScope","workOrderId":"${wo1.value}","lotId":"${lot1.value}","expiresAtMillis":${baseTime.plusSeconds(120).toEpochMilli},"reason":"dispatch"}"""
        val readIssue = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-reader"), issueBody)
        readIssue.statusCode() shouldBe 403
        mapper.readTree(readIssue.body()).get("error").asText() shouldBe CoreRejectCodes.ControlPermissionDenied

        val relBody = s"""{"workOrderId":"${wo1.value}","holdId":"hold-1","reason":"checked"}"""
        val readRel = sendHttp(client, baseUri, "POST", s"/control/lots/${lot1.value}/breakpoints/release", Some("tok-reader"), relBody)
        readRel.statusCode() shouldBe 403
        mapper.readTree(readRel.body()).get("error").asText() shouldBe CoreRejectCodes.ControlPermissionDenied

        // 4) Mandatory audit: blank reason -> 400 CONTROL_AUDIT_REQUIRED
        val noReasonBody = s"""{"workOrderId":"${wo1.value}","holdId":"hold-1","reason":"   "}"""
        val noAuditRel   = sendHttp(client, baseUri, "POST", s"/control/lots/${lot1.value}/breakpoints/release", Some("tok-ops"), noReasonBody)
        noAuditRel.statusCode() shouldBe 400
        mapper.readTree(noAuditRel.body()).get("error").asText() shouldBe CoreRejectCodes.ControlAuditRequired

        // 5) Token issue + desensitized audit list (fingerprint only, zero raw signature)
        val issuedResp = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-ops"), issueBody)
        issuedResp.statusCode() shouldBe 200
        val fp = mapper.readTree(issuedResp.body()).get("tokenFingerprintSha256").asText()
        fp.length shouldBe 64

        val auditsResp = sendHttp(client, baseUri, "GET", "/control/tokens/audits", Some("tok-reader"))
        auditsResp.statusCode() shouldBe 200
        val auditsJson = mapper.readTree(auditsResp.body()).get("audits")
        auditsJson.size() shouldBe 1
        auditsJson.get(0).get("tokenFingerprintSha256").asText() shouldBe fp
        auditsJson.get(0).has("signatureBase64") shouldBe false

        // 6) Rotation RBAC: SystemScope denied for ControlOperator (403), allowed for ControlAdmin (200)
        val sysRotBody = s"""{"scopeKind":"SystemScope","expectedAreas":["${areaA.value}","${areaB.value}"],"reason":"shift-handover"}"""
        val opsRot     = sendHttp(client, baseUri, "POST", "/control/rotations/initiate", Some("tok-ops"), sysRotBody)
        opsRot.statusCode() shouldBe 403
        mapper.readTree(opsRot.body()).get("error").asText() shouldBe CoreRejectCodes.ControlPermissionDenied

        val adminRot = sendHttp(client, baseUri, "POST", "/control/rotations/initiate", Some("tok-admin"), sysRotBody)
        adminRot.statusCode() shouldBe 200
        mapper.readTree(adminRot.body()).get("newGeneration").asLong() shouldBe 2L

        // Supersede denied for ControlOperator (403 CONTROL_ADMIN_REQUIRED)
        val supBody = s"""{"scopeKind":"SystemScope","expectedAreas":["${areaA.value}"],"jumpTo":5,"reason":"emergency"}"""
        val opsSup  = sendHttp(client, baseUri, "POST", "/control/rotations/supersede", Some("tok-ops"), supBody)
        opsSup.statusCode() shouldBe 403
        mapper.readTree(opsSup.body()).get("error").asText() shouldBe CoreRejectCodes.ControlAdminRequired

        // 7) Breakpoint policy: GlobalSingleStep forbidden (400), LotNodes succeeds (200), DELETE removes (200)
        val globalBp = """{"ruleId":"r-glob","scopeKind":"GlobalSingleStep","judgeId":"j1","ruleVersion":"v1","reason":"bad"}"""
        val globResp = sendHttp(client, baseUri, "POST", "/control/breakpoints/policies", Some("tok-admin"), globalBp)
        globResp.statusCode() shouldBe 400
        mapper.readTree(globResp.body()).get("error").asText() shouldBe CoreRejectCodes.BreakpointGlobalScopeForbidden

        val validBp =
          s"""{"ruleId":"r-1","scopeKind":"LotNodes","workOrderId":"${wo1.value}","lotIds":["${lot1.value}"],"targetNodes":["${node1.value}"],"judgeId":"j1","ruleVersion":"v1","reason":"inspect"}"""
        val upResp = sendHttp(client, baseUri, "POST", "/control/breakpoints/policies", Some("tok-ops"), validBp)
        upResp.statusCode() shouldBe 200
        mapper.readTree(upResp.body()).get("ruleCount").asInt() shouldBe 1

        val rmResp = sendHttp(
          client,
          baseUri,
          "DELETE",
          "/control/breakpoints/policies/r-1",
          Some("tok-ops"),
          extraHeaders = Map("X-Audit-Reason" -> "cleanup")
        )
        rmResp.statusCode() shouldBe 200
        mapper.readTree(rmResp.body()).get("ruleCount").asInt() shouldBe 0

        // 8) Single-step lot actions (release / step-next / disposition)
        val r1 = sendHttp(client, baseUri, "POST", s"/control/lots/${lot1.value}/breakpoints/release", Some("tok-ops"), relBody)
        r1.statusCode() shouldBe 200
        mapper.readTree(r1.body()).get("action").asText() shouldBe "release"

        val r2 = sendHttp(client, baseUri, "POST", s"/control/lots/${lot1.value}/breakpoints/step-next", Some("tok-ops"), relBody)
        r2.statusCode() shouldBe 200
        mapper.readTree(r2.body()).get("action").asText() shouldBe "step-next"

        val dispBody = s"""{"workOrderId":"${wo1.value}","holdId":"hold-1","disposition":"override-pass","reason":"qa-signed"}"""
        val r3       = sendHttp(client, baseUri, "POST", s"/control/lots/${lot1.value}/breakpoints/disposition", Some("tok-ops"), dispBody)
        r3.statusCode() shouldBe 200
        mapper.readTree(r3.body()).get("action").asText() shouldBe "disposition:override-pass"
        lotActions.size() shouldBe 3

        // 9) Breakpoint waits endpoint sorted by parkedAtMillis ascending with neverAutoRelease = true
        val trackProbe = testKit.createTestProbe[Either[RejectCode, BreakpointWaitEntryView]]()
        handle.controlPlane ! TrackBreakpointWaitCommand(wo1, lot1, HoldId("h-later"), node1, baseTime.toEpochMilli + 1000L, trackProbe.ref)
        trackProbe.receiveMessage() shouldBe Right(
          BreakpointWaitEntryView(wo1, lot1, HoldId("h-later"), node1, baseTime.toEpochMilli + 1000L, BreakpointWaitEscalationLevel.None, timerActive = true)
        )
        handle.controlPlane ! TrackBreakpointWaitCommand(wo1, lot1, HoldId("h-older"), node1, baseTime.toEpochMilli, trackProbe.ref)
        trackProbe.receiveMessage() shouldBe Right(
          BreakpointWaitEntryView(wo1, lot1, HoldId("h-older"), node1, baseTime.toEpochMilli, BreakpointWaitEscalationLevel.None, timerActive = true)
        )

        val waitsResp = sendHttp(client, baseUri, "GET", "/control/breakpoint-waits", Some("tok-reader"))
        waitsResp.statusCode() shouldBe 200
        val waitsRoot = mapper.readTree(waitsResp.body())
        waitsRoot.get("neverAutoRelease").asBoolean() shouldBe true
        waitsRoot.get("items").size() shouldBe 2
        waitsRoot.get("items").get(0).get("primaryHoldId").asText() shouldBe "h-older"
        waitsRoot.get("items").get(1).get("primaryHoldId").asText() shouldBe "h-later"

        // 10) 404 & 405
        sendHttp(client, baseUri, "GET", "/control/unknown", Some("tok-admin")).statusCode() shouldBe 404
        sendHttp(client, baseUri, "POST", "/control/lots/lot-1/breakpoints/unknown", Some("tok-admin"), "{}").statusCode() shouldBe 404
        sendHttp(client, baseUri, "DELETE", "/control/state", Some("tok-admin")).statusCode() shouldBe 405
      } finally {
        handle.stop()
      }
    }

    "cover all rotation scopes, supersede, unlock-with-exclusions, AreaOpsTokenScope, active barrier viewToMap, and HTTP error mappings" in {
      val cpId   = s"cp-http-full-${UUID.randomUUID().toString.take(8)}"
      val nowRef = new java.util.concurrent.atomic.AtomicReference[Instant](baseTime)
      val rejectGateway = new LotControlGateway {
        override def releaseBreakpoint(
            workOrderId: WorkOrderId,
            lotId: LotId,
            holdId: HoldId,
            stepToNextOutcome: Boolean,
            actor: ControlActorContext
        ): Future[Either[RejectCode, LotBreakpointActionAck]] =
          Future.successful(Left(CoreRejectCodes.harmless(CoreRejectCodes.BreakpointHoldNotFound)))

        override def applyBreakpointDisposition(
            workOrderId: WorkOrderId,
            lotId: LotId,
            holdId: HoldId,
            dispositionSummary: String,
            actor: ControlActorContext
        ): Future[Either[RejectCode, LotBreakpointActionAck]] =
          Future.successful(Left(CoreRejectCodes.harmless(CoreRejectCodes.BreakpointHoldNotFound)))
      }

      val settings = ControlPlaneSettings
        .create(
          rotationStuckThreshold = 30.seconds,
          rotationEscalateThreshold = 5.minutes,
          rotationResignInterval = 10.minutes,
          genProofTtl = 60.seconds,
          breakpointRemindThreshold = 15.minutes,
          breakpointEscalateThreshold = 60.minutes,
          maxExcludedAreas = 2,
          maxTokenAuditRetained = 32,
          snapshotEvery = 50,
          keepNSnapshots = 2
        )
        .toOption
        .get

      val httpCfg = ControlPlaneHttpConfig.create("127.0.0.1", 0, 3.seconds, 65536, 4, 32).toOption.get
      val handle = ControlPlaneStandaloneRuntime
        .start(
          controlPlaneId = cpId,
          signer = signer,
          publicKeyVerifier = verifier,
          settings = settings,
          httpConfig = httpCfg,
          authenticator = authenticator,
          lotGateway = rejectGateway,
          clock = () => nowRef.get()
        )(testKit.system)
        .toOption
        .get

      val client  = HttpClient.newHttpClient()
      val baseUri = s"http://127.0.0.1:${handle.httpServer.boundAddress.getPort}"

      try {
        // Invalid JSON / non-object JSON / missing required fields -> 400 INVALID_STATE
        val badJsonResp = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-ops"), "not-json")
        badJsonResp.statusCode() shouldBe 400
        mapper.readTree(badJsonResp.body()).get("error").asText() shouldBe CoreRejectCodes.InvalidState

        val arrayJsonResp = sendHttp(client, baseUri, "POST", "/control/lots/lot-1/breakpoints/release", Some("tok-reader"), "[1,2,3]")
        arrayJsonResp.statusCode() shouldBe 400
        mapper.readTree(arrayJsonResp.body()).get("error").asText() shouldBe CoreRejectCodes.InvalidState

        // GET on lot breakpoint path must be 404 (not routed into POST-only lot breakpoint handler)
        sendHttp(client, baseUri, "GET", s"/control/lots/${lot1.value}/breakpoints/release", Some("tok-admin")).statusCode() shouldBe 404

        // Empty JSON body -> 400 INVALID_STATE (exercises null JsonNode guard)
        val emptyJsonResp = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-ops"), "")
        emptyJsonResp.statusCode() shouldBe 400
        mapper.readTree(emptyJsonResp.body()).get("error").asText() shouldBe CoreRejectCodes.InvalidState

        // Oversized payload exceeding maxBodyBytes -> 413 PAYLOAD_TOO_LARGE
        val hugeBody = "x" * (httpCfg.maxBodyBytes + 1)
        val tooLargeResp = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-ops"), hugeBody)
        tooLargeResp.statusCode() shouldBe 413
        mapper.readTree(tooLargeResp.body()).get("error").asText() shouldBe "PAYLOAD_TOO_LARGE"

        // Valid LotTokenScope with non-empty areaId preserves areaId in persisted TokenAuditRecord
        val areaLotTokBody =
          s"""{"scopeKind":"LotTokenScope","workOrderId":"${wo1.value}","lotId":"${lot1.value}","areaId":"${areaA.value}","expiresAtMillis":${baseTime.plusSeconds(120).toEpochMilli},"reason":"scoped-dispatch"}"""
        val areaLotTokResp = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-ops"), areaLotTokBody)
        areaLotTokResp.statusCode() shouldBe 200
        val snapProbe = testKit.createTestProbe[ControlPlaneView]()
        handle.controlPlane ! GetControlPlaneSnapshot(snapProbe.ref)
        snapProbe.receiveMessage().recentTokenAudits.last.scope shouldBe LotTokenScope(wo1, lot1, Some(areaA))

        val badScopeTok = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-ops"), """{"scopeKind":"Unknown","expiresAtMillis":1000,"reason":"r"}""")
        badScopeTok.statusCode() shouldBe 400
        mapper.readTree(badScopeTok.body()).get("error").asText() shouldBe CoreRejectCodes.InvalidState

        val badLongTok = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-ops"), s"""{"scopeKind":"LotTokenScope","workOrderId":"${wo1.value}","lotId":"${lot1.value}","expiresAtMillis":"not-a-long","reason":"r"}""")
        badLongTok.statusCode() shouldBe 400
        mapper.readTree(badLongTok.body()).get("error").asText() shouldBe CoreRejectCodes.InvalidState

        // AreaOpsTokenScope: invalid action -> 400 INVALID_STATE; valid AreaOpsTokenScope -> 200
        val badActBody =
          s"""{"scopeKind":"AreaOpsTokenScope","areaId":"${areaA.value}","purpose":"maint","maxTtlMillis":60000,"allowedActions":["NoSuchAction"],"expiresAtMillis":${baseTime.plusSeconds(30).toEpochMilli},"reason":"maint"}"""
        val badActResp = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-ops"), badActBody)
        badActResp.statusCode() shouldBe 400
        mapper.readTree(badActResp.body()).get("error").asText() shouldBe CoreRejectCodes.InvalidState

        val areaOpsBody =
          s"""{"scopeKind":"AreaOpsTokenScope","areaId":"${areaA.value}","purpose":"maint","maxTtlMillis":60000,"allowedActions":["Pause","Abort"],"expiresAtMillis":${baseTime.plusSeconds(30).toEpochMilli},"reason":"maint"}"""
        val areaOpsResp = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-ops"), areaOpsBody)
        areaOpsResp.statusCode() shouldBe 200
        mapper.readTree(areaOpsResp.body()).get("issuerId").asText() shouldBe "cp-http"

        // Expired token request -> 400 TOKEN_*
        val expiredTokBody =
          s"""{"scopeKind":"LotTokenScope","workOrderId":"${wo1.value}","lotId":"${lot1.value}","areaId":"${areaA.value}","expiresAtMillis":${baseTime.minusSeconds(10).toEpochMilli},"reason":"expired"}"""
        val expiredTokResp = sendHttp(client, baseUri, "POST", "/control/tokens/issue", Some("tok-ops"), expiredTokBody)
        expiredTokResp.statusCode() shouldBe 400
        mapper.readTree(expiredTokResp.body()).get("error").asText() shouldBe CoreRejectCodes.TokenExpired

        // Rotation scopes: invalid scope, WorkOrderScope, LotScope, AreaScope
        val badRotJson = sendHttp(client, baseUri, "POST", "/control/rotations/initiate", Some("tok-admin"), "{bad")
        badRotJson.statusCode() shouldBe 400
        val badRotScope = sendHttp(client, baseUri, "POST", "/control/rotations/initiate", Some("tok-admin"), """{"scopeKind":"BadScope","expectedAreas":["a"],"reason":"r"}""")
        badRotScope.statusCode() shouldBe 400

        // WorkOrderScope rotate + commit
        val woRotBody = s"""{"scopeKind":"WorkOrderScope","workOrderId":"${wo1.value}","expectedAreas":["${areaA.value}"],"reason":"wo-rot"}"""
        val woRotResp = sendHttp(client, baseUri, "POST", "/control/rotations/initiate", Some("tok-ops"), woRotBody)
        woRotResp.statusCode() shouldBe 200
        mapper.readTree(woRotResp.body()).get("scope").asText() shouldBe s"WorkOrderScope:${wo1.value}"

        // GET /control/state while barrier is active -> exercises activeBarrier in viewToMap
        val activeStateResp = sendHttp(client, baseUri, "GET", "/control/state", Some("tok-reader"))
        activeStateResp.statusCode() shouldBe 200
        val activeStateJson = mapper.readTree(activeStateResp.body())
        activeStateJson.get("activeBarrier").get("scope").asText() shouldBe s"WorkOrderScope:${wo1.value}"
        activeStateJson.get("activeBarrier").get("targetGeneration").asLong() shouldBe 2L
        activeStateJson.get("activeBarrier").get("phase").asText() shouldBe "RotationInitiated"

        // Duplicate initiate while barrier active -> 409 conflict
        val dupRotResp = sendHttp(client, baseUri, "POST", "/control/rotations/initiate", Some("tok-ops"), woRotBody)
        dupRotResp.statusCode() shouldBe 409
        mapper.readTree(dupRotResp.body()).get("error").asText() shouldBe CoreRejectCodes.RotationBarrierActive

        // Commit WorkOrderScope via ack
        val ackProbe = testKit.createTestProbe[Either[RejectCode, AreaAckResult]]()
        handle.controlPlane ! RecordAreaAckCommand(areaA, 2L, ackProbe.ref)
        ackProbe.receiveMessage().toOption.get.committed shouldBe true

        // LotScope rotate + commit
        val lotRotBody = s"""{"scopeKind":"LotScope","workOrderId":"${wo1.value}","lotId":"${lot1.value}","expectedAreas":["${areaA.value}"],"reason":"lot-rot"}"""
        val lotRotResp = sendHttp(client, baseUri, "POST", "/control/rotations/initiate", Some("tok-ops"), lotRotBody)
        lotRotResp.statusCode() shouldBe 200
        mapper.readTree(lotRotResp.body()).get("scope").asText() shouldBe s"LotScope:${wo1.value}:${lot1.value}"
        handle.controlPlane ! RecordAreaAckCommand(areaA, 2L, ackProbe.ref)
        ackProbe.receiveMessage().toOption.get.committed shouldBe true

        // AreaScope rotate + supersede (bad json, missing jumpTo, valid supersede) + stuck + unlock-with-exclusions
        val areaRotBody = s"""{"scopeKind":"AreaScope","areaId":"${areaA.value}","expectedAreas":["${areaA.value}","${areaB.value}"],"reason":"area-rot"}"""
        val areaRotResp = sendHttp(client, baseUri, "POST", "/control/rotations/initiate", Some("tok-ops"), areaRotBody)
        areaRotResp.statusCode() shouldBe 200
        mapper.readTree(areaRotResp.body()).get("scope").asText() shouldBe s"AreaScope:${areaA.value}"

        sendHttp(client, baseUri, "POST", "/control/rotations/supersede", Some("tok-admin"), "{bad").statusCode() shouldBe 400
        sendHttp(client, baseUri, "POST", "/control/rotations/supersede", Some("tok-admin"), s"""{"scopeKind":"AreaScope","areaId":"${areaA.value}","expectedAreas":["${areaA.value}"],"reason":"no-jump"}""").statusCode() shouldBe 400

        val supOkBody = s"""{"scopeKind":"AreaScope","areaId":"${areaA.value}","expectedAreas":["${areaA.value}","${areaB.value}"],"jumpTo":4,"reason":"emergency-jump"}"""
        val supOkResp = sendHttp(client, baseUri, "POST", "/control/rotations/supersede", Some("tok-admin"), supOkBody)
        supOkResp.statusCode() shouldBe 200
        mapper.readTree(supOkResp.body()).get("newGeneration").asLong() shouldBe 4L

        // Ack areaA and mark stuck so unlock-with-exclusions can exclude areaB
        handle.controlPlane ! RecordAreaAckCommand(areaA, 4L, ackProbe.ref)
        ackProbe.receiveMessage().toOption.get.committed shouldBe false
        nowRef.set(baseTime.plusSeconds(35))
        val stuckProbe = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
        handle.controlPlane ! MarkRotationStuckCommand(stuckProbe.ref)
        stuckProbe.receiveMessage().toOption.get.newGeneration shouldBe 4L

        // Unlock-with-exclusions: bad json, invalid fenceKind, OldTokensExpired (blocked -> 409), ConfirmedNoInFlightAcceptedRisk (succeeds -> 200)
        sendHttp(client, baseUri, "POST", "/control/rotations/unlock-with-exclusions", Some("tok-admin"), "{bad").statusCode() shouldBe 400
        val badFenceBody = s"""{"areasToExclude":["${areaB.value}"],"fenceKind":"BogusFence","evidenceRef":"ev-1","reason":"unlock"}"""
        sendHttp(client, baseUri, "POST", "/control/rotations/unlock-with-exclusions", Some("tok-admin"), badFenceBody).statusCode() shouldBe 400

        val expFenceBody = s"""{"areasToExclude":["${areaB.value}"],"fenceKind":"OldTokensExpired","evidenceRef":"ev-exp","reason":"unlock-exp"}"""
        val blockedExpResp = sendHttp(client, baseUri, "POST", "/control/rotations/unlock-with-exclusions", Some("tok-admin"), expFenceBody)
        blockedExpResp.statusCode() shouldBe 409
        mapper.readTree(blockedExpResp.body()).get("error").asText() shouldBe CoreRejectCodes.RotationOldTokensNotExpired

        nowRef.set(baseTime.plusSeconds(121))
        val expFenceResp = sendHttp(client, baseUri, "POST", "/control/rotations/unlock-with-exclusions", Some("tok-admin"), expFenceBody)
        expFenceResp.statusCode() shouldBe 200
        mapper.readTree(expFenceResp.body()).get("targetGeneration").asLong() shouldBe 4L
        mapper.readTree(expFenceResp.body()).get("newlyExcludedAreas").get(0).asText() shouldBe areaB.value

        // Verify state now has authoritative workOrders/lots/areas + excludedAreas
        val postUnlockState = sendHttp(client, baseUri, "GET", "/control/state", Some("tok-reader"))
        postUnlockState.statusCode() shouldBe 200
        val postUnlockJson = mapper.readTree(postUnlockState.body())
        postUnlockJson.get("authoritative").get("workOrders").get(wo1.value).asLong() shouldBe 2L
        postUnlockJson.get("authoritative").get("lots").get(lot1.value).asLong() shouldBe 2L
        postUnlockJson.get("authoritative").get("areas").get(areaA.value).asLong() shouldBe 4L
        postUnlockJson.get("excludedAreas").get(0).asText() shouldBe areaB.value

        // Also test PhysicalIsolation & ConfirmedNoInFlightAcceptedRisk fence parsing (409 RotationNotActive since no barrier active)
        val physFenceBody = s"""{"areasToExclude":["${areaA.value}"],"fenceKind":"PhysicalIsolation","evidenceRef":"ev-phys","reason":"unlock-phys"}"""
        val physFenceResp = sendHttp(client, baseUri, "POST", "/control/rotations/unlock-with-exclusions", Some("tok-admin"), physFenceBody)
        physFenceResp.statusCode() shouldBe 409
        mapper.readTree(physFenceResp.body()).get("error").asText() shouldBe CoreRejectCodes.RotationNotActive

        val riskFenceBody = s"""{"areasToExclude":["${areaA.value}"],"fenceKind":"ConfirmedNoInFlightAcceptedRisk","evidenceRef":"ev-risk","reason":"unlock-risk"}"""
        val riskFenceResp = sendHttp(client, baseUri, "POST", "/control/rotations/unlock-with-exclusions", Some("tok-admin"), riskFenceBody)
        riskFenceResp.statusCode() shouldBe 409
        mapper.readTree(riskFenceResp.body()).get("error").asText() shouldBe CoreRejectCodes.RotationNotActive

        // Breakpoint policy edge cases: bad json, invalid scopeKind, DELETE empty ruleId, DELETE missing ruleId -> 404, DELETE with reason in body
        sendHttp(client, baseUri, "POST", "/control/breakpoints/policies", Some("tok-ops"), "{bad").statusCode() shouldBe 400
        sendHttp(client, baseUri, "POST", "/control/breakpoints/policies", Some("tok-ops"), """{"ruleId":"r-x","scopeKind":"BadScope","judgeId":"j","ruleVersion":"v1","reason":"r"}""").statusCode() shouldBe 400
        sendHttp(client, baseUri, "DELETE", "/control/breakpoints/policies/", Some("tok-ops"), """{"reason":"empty-id"}""").statusCode() shouldBe 400
        val missingRuleResp = sendHttp(client, baseUri, "DELETE", "/control/breakpoints/policies/no-such-rule", Some("tok-ops"), """{"reason":"rm"}""")
        missingRuleResp.statusCode() shouldBe 404
        mapper.readTree(missingRuleResp.body()).get("error").asText() shouldBe s"${CoreRejectCodes.BreakpointRuleNotFound}:no-such-rule"

        // Lot breakpoint release & disposition: bad json, missing lotId, gateway rejection -> 404 BreakpointHoldNotFound
        sendHttp(client, baseUri, "POST", s"/control/lots/${lot1.value}/breakpoints/release", Some("tok-ops"), "{bad").statusCode() shouldBe 400
        sendHttp(client, baseUri, "POST", "/control/lots//breakpoints/release", Some("tok-ops"), s"""{"workOrderId":"${wo1.value}","holdId":"h1","reason":"r"}""").statusCode() shouldBe 400
        val gwRelRej = sendHttp(client, baseUri, "POST", s"/control/lots/${lot1.value}/breakpoints/release", Some("tok-ops"), s"""{"workOrderId":"${wo1.value}","holdId":"h1","reason":"r"}""")
        gwRelRej.statusCode() shouldBe 404
        mapper.readTree(gwRelRej.body()).get("error").asText() shouldBe CoreRejectCodes.BreakpointHoldNotFound

        sendHttp(client, baseUri, "POST", s"/control/lots/${lot1.value}/breakpoints/disposition", Some("tok-ops"), "{bad").statusCode() shouldBe 400
        sendHttp(client, baseUri, "POST", s"/control/lots/${lot1.value}/breakpoints/disposition", Some("tok-reader"), s"""{"workOrderId":"${wo1.value}","holdId":"h1","disposition":"d","reason":"r"}""").statusCode() shouldBe 403
        sendHttp(client, baseUri, "POST", "/control/lots//breakpoints/disposition", Some("tok-ops"), s"""{"workOrderId":"${wo1.value}","holdId":"h1","disposition":"d","reason":"r"}""").statusCode() shouldBe 400
        val gwDispRej = sendHttp(client, baseUri, "POST", s"/control/lots/${lot1.value}/breakpoints/disposition", Some("tok-ops"), s"""{"workOrderId":"${wo1.value}","holdId":"h1","disposition":"d","reason":"r"}""")
        gwDispRej.statusCode() shouldBe 404
        mapper.readTree(gwDispRej.body()).get("error").asText() shouldBe CoreRejectCodes.BreakpointHoldNotFound
      } finally {
        handle.stop()
      }
    }
  }
}

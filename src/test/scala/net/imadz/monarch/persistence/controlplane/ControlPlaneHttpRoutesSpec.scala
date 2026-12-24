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
      case "GET"    => builder.GET()
      case "DELETE" => builder.DELETE()
      case other    => builder.method(other, HttpRequest.BodyPublishers.ofString(body))
    }
    client.send(builder.build(), HttpResponse.BodyHandlers.ofString())
  }

  "ControlPlaneHttpConfig" should {
    "validate host, port, and askTimeout fail-closed" in {
      ControlPlaneHttpConfig.create("  ", 8080, 3.seconds) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpHost"))
      ControlPlaneHttpConfig.create("127.0.0.1", -1, 3.seconds) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpPort"))
      ControlPlaneHttpConfig.create("127.0.0.1", 65536, 3.seconds) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpPort"))
      ControlPlaneHttpConfig.create("127.0.0.1", 0, 0.millis) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpAskTimeout"))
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

      val httpCfg = ControlPlaneHttpConfig.create("127.0.0.1", 0, 3.seconds).toOption.get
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
        sendHttp(client, baseUri, "DELETE", "/control/state", Some("tok-admin")).statusCode() shouldBe 405
      } finally {
        handle.stop()
      }
    }
  }
}

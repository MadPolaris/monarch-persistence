package net.imadz.monarch.persistence

import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.Behaviors
import akka.cluster.sharding.typed.scaladsl.ClusterSharding
import akka.cluster.typed.{Cluster, Join}
import akka.persistence.testkit.PersistenceTestKitPlugin
import akka.util.{ByteString, Timeout}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.persistence.batch._
import net.imadz.monarch.persistence.operation.ExternalOperationPort
import net.imadz.monarch.persistence.operation.OperationProtocol._
import net.imadz.monarch.persistence.resource.{ResourceEvidenceValidator, ResourceProtocol}
import net.imadz.monarch.persistence.workflow._
import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

final class ShardedMultiStageWorkflowSpec extends AnyFunSuite {

  private def withClusterSystem[A](name: String)(body: (ActorSystem[Nothing], ClusterSharding, ExecutionContext) => A): A = {
    val cfg = ConfigFactory.parseString(
      s"""
         |akka {
         |  loglevel = "WARNING"
         |  actor.provider = "cluster"
         |  actor.allow-java-serialization = off
         |  remote.artery {
         |    canonical.hostname = "127.0.0.1"
         |    canonical.port = 0
         |  }
         |  cluster {
         |    jmx.multi-mbeans-in-same-jvm = on
         |    sharding.number-of-shards = 8
         |  }
         |  persistence {
         |    journal.plugin = "akka.persistence.testkit.journal"
         |    snapshot-store.plugin = "akka.persistence.no-snapshot-store"
         |    testkit.events.serialize = true
         |  }
         |}
         |monarch.operation {
         |  io-timeout = 2s
         |  check-interval = 60ms
         |  max-checks = 2
         |  manual-check-budget = 3
         |}
         |monarch.delivery {
         |  query-timeout = 2s
         |  poll-interval = 60ms
         |  max-polls = 100
         |}
         |""".stripMargin
    ).withFallback(PersistenceTestKitPlugin.config).withFallback(ConfigFactory.defaultReference()).resolve()

    val system: ActorSystem[Nothing] = ActorSystem[Nothing](Behaviors.empty[Nothing], name, cfg)
    try {
      val cluster = Cluster(system)
      cluster.manager ! Join(cluster.selfMember.address)
      val deadline = System.currentTimeMillis() + 10000L
      while (cluster.selfMember.status != akka.cluster.MemberStatus.Up && System.currentTimeMillis() < deadline) {
        Thread.sleep(50L)
      }
      assert(cluster.selfMember.status == akka.cluster.MemberStatus.Up, "Single-node test cluster failed to reach Up")
      val sharding = ClusterSharding(system)
      body(system, sharding, system.executionContext)
    } finally {
      system.terminate()
      Await.ready(system.whenTerminated, 15.seconds)
    }
  }

  private def pollDrained(host: ShardedWorkflowHost, jobId: String, timeoutMs: Long = 20000L)(
      pred: BatchProtocol.View => Boolean
  ): BatchProtocol.View = {
    implicit val timeout: Timeout = Timeout(5.seconds)
    val jobRef = host.job(jobId)
    val deadline = System.currentTimeMillis() + timeoutMs
    var last: BatchProtocol.View = null
    while (System.currentTimeMillis() < deadline) {
      val reply = Await.result(jobRef.ask[BatchProtocol.Reply](r => BatchProtocol.Get(r, -1L, 100)), 5.seconds)
      reply match {
        case BatchProtocol.Current(v) =>
          last = v
          if (pred(v)) return v
        case _ => ()
      }
      Thread.sleep(50L)
    }
    fail(s"Timed out waiting for sharded job=$jobId; last=$last")
  }

  private def permissiveProofValidator: ResourceEvidenceValidator = new ResourceEvidenceValidator {
    override def validate(grant: ResourceProtocol.Grant, proof: ResourceProtocol.Proof): Either[String, Unit] =
      if (proof.operationKey == grant.ownerOperationKey && proof.evidence.nonEmpty) Right(())
      else Left("proof owner mismatch")
  }

  private def okProof(req: Request, result: ByteString, taskId: String = "task-1"): Succeeded =
    Succeeded(result, Evidence(req.operationKey, req.fingerprint, req.ledgerEpoch, Some(taskId), result))

  private def evidenceValidator(req: Request, obs: WithEvidence): Either[String, Unit] = {
    val ev = obs.evidence
    if (ev.operationKey == req.operationKey && ev.requestDigest == req.fingerprint && ev.ledgerEpoch == req.ledgerEpoch)
      Right(())
    else Left("evidence mismatch")
  }

  test("ShardedWorkflowHost: backward-compatible single-stage Bank workflow runs on ClusterSharding with Protobuf serialization") {
    withClusterSystem("sharded-bank-single") { (system, sharding, ec) =>
      implicit val execCtx: ExecutionContext = ec
      implicit val timeout: Timeout = Timeout(5.seconds)

      val settings = BatchSettings(maxAcceptedItems = 20, maxActiveItems = 20, pollIntervalMillis = 50, callTimeoutMillis = 3000)
      val program = new WorkflowProgram {
        override val definition: BatchDefinition = BatchDefinition(
          "bank-single", "1",
          Vector(
            AreaDefinition("recharge", "1", BatchPolicy.countOrWait(5, 50), Map("ftp" -> 1), parallelism = 2, maxExecutions = 2),
            AreaDefinition("purchase", "1", BatchPolicy.single, Map("ta" -> 1), parallelism = 2, maxExecutions = 1)
          ),
          settings
        )
        override val capacities: Map[String, Int] = Map("ftp" -> 2, "ta" -> 2)
        override val resourceEvidence: ResourceEvidenceValidator = permissiveProofValidator
        override def operation(m: BatchManifest): Request = Request(
          m.operationKey, m.items.map(_.itemId).mkString(","), "execute", "bank", "1", "ledger-1",
          BatchCodec.manifestToBytes(m), Some(m.reservationId)
        )
        override def connector(area: String): ExternalOperationPort = new ExternalOperationPort {
          override val connectorId: String = "bank"
          override val connectorVersion: String = "1"
          override def submit(req: Request): Future[Observation] = {
            val m = BatchCodec.manifestFromBytes(req.payload)
            val result = ByteString(m.items.map { i =>
              val status = if (area == "recharge" && i.itemId == "item-retry" && i.execution == 0) "RETRY" else "OK"
              s"${i.itemId}=$status"
            }.mkString(","), UTF_8)
            Future.successful(Confirmed(okProof(req, result)))
          }
          override def query(req: Request, lastEvidence: Option[Evidence]): Future[Observation] =
            Future.successful(NotFound("unused"))
          override def validateEvidence(req: Request, obs: WithEvidence): Either[String, Unit] =
            evidenceValidator(req, obs)
        }
        override def complete(m: BatchManifest, terminal: Terminal): Either[String, BatchCompletion] = terminal match {
          case Succeeded(res, _) =>
            val map = res.utf8String.split(",").map(_.split("=", 2)).map(a => a(0) -> a(1)).toMap
            val decisions = m.items.map { item =>
              val d: ItemDisposition = (m.area, map(item.itemId)) match {
                case ("recharge", "OK")    => ItemDisposition.Route("purchase", "fund-1")
                case ("recharge", "RETRY") => ItemDisposition.Retry(50L)
                case ("purchase", "OK")    => ItemDisposition.Completed(ByteString(s"bought:${item.itemId}", UTF_8).toVector)
                case _                     => ItemDisposition.Failed("unexpected")
              }
              ItemDecision(item.itemId, d)
            }
            Right(BatchCompletion(decisions, ResourceDisposition.Release(res.toVector)))
          case _ => Left("not succeeded")
        }
      }

      val host = new ShardedWorkflowHost(system, sharding, "bank-single-ns", program)
      val jobId = "job-s1"
      val job = host.job(jobId)
      Vector("item-ok", "item-retry").zipWithIndex.foreach { case (id, seq) =>
        assert(Await.result(job.ask[BatchProtocol.Reply](r =>
          BatchProtocol.Offer(seq.toLong, id, ByteString(id, UTF_8), "recharge", "bank-1", r)
        ), 5.seconds).isInstanceOf[BatchProtocol.Accepted])
      }
      assert(Await.result(job.ask[BatchProtocol.Reply](r => BatchProtocol.CloseInput(r)), 5.seconds).isInstanceOf[BatchProtocol.Current])

      val drained = pollDrained(host, jobId)(v => v.phase == "Drained" && v.succeeded == 2 && v.failed == 0)
      val byId = drained.items.map(i => i.itemId -> i).toMap
      assert(byId("item-ok").executions == Map("recharge" -> 1, "purchase" -> 1))
      assert(byId("item-retry").executions == Map("recharge" -> 2, "purchase" -> 1))
    }
  }

  test("ShardedWorkflowHost: 2-stage area (upload -> notify_and_poll) with async Accepted -> Running -> Confirmed polling") {
    withClusterSystem("sharded-bank-2stage") { (system, sharding, ec) =>
      implicit val execCtx: ExecutionContext = ec
      implicit val timeout: Timeout = Timeout(5.seconds)

      val uploadSubmits = new AtomicInteger(0)
      val notifySubmits = new AtomicInteger(0)
      val notifyQueries = new AtomicInteger(0)
      val observedPrevStageResult = new AtomicReference[String]("")

      val settings = BatchSettings(maxAcceptedItems = 20, maxActiveItems = 20, pollIntervalMillis = 50, callTimeoutMillis = 3000)
      val program = new WorkflowProgram {
        override val definition: BatchDefinition = BatchDefinition(
          "bank-2stage", "1",
          Vector(
            AreaDefinition("recharge", "1", BatchPolicy.countOrWait(5, 50), Map("sftp-eams" -> 1), parallelism = 2, maxExecutions = 1),
            AreaDefinition("purchase", "1", BatchPolicy.single, Map("ta" -> 1), parallelism = 2, maxExecutions = 1)
          ),
          settings
        )
        override val capacities: Map[String, Int] = Map("sftp-eams" -> 2, "ta" -> 2)
        override val resourceEvidence: ResourceEvidenceValidator = permissiveProofValidator

        // Declare 2 durable stages ONLY for `recharge`; `purchase` inherits default Vector("execute")
        override def stages(area: String): Vector[String] =
          if (area == "recharge") Vector("upload", "notify_and_poll") else super.stages(area)

        override def operation(m: BatchManifest): Request = Request(
          m.operationKey, m.items.map(_.itemId).mkString(","), "execute", "bank-2s", "1", "ledger-1",
          BatchCodec.manifestToBytes(m), Some(m.reservationId)
        )

        override def stageOperation(area: String, stage: String, m: BatchManifest, previousStageResult: ByteString): Request = {
          if (area == "recharge" && stage == "notify_and_poll") {
            observedPrevStageResult.set(previousStageResult.utf8String)
          }
          Request(
            operationKey = s"${m.batchId}/$stage",
            effectKey = s"${m.batchId}:$stage:${m.items.map(_.itemId).mkString(",")}",
            stepId = stage,
            connectorId = "bank-2s",
            connectorVersion = "1",
            ledgerEpoch = "ledger-1",
            payload = if (previousStageResult.nonEmpty) previousStageResult else BatchCodec.manifestToBytes(m),
            reservationId = Some(m.reservationId)
          )
        }

        override def connector(area: String): ExternalOperationPort = new ExternalOperationPort {
          override val connectorId: String = "bank-2s"
          override val connectorVersion: String = "1"
          override def submit(req: Request): Future[Observation] =
            Future.successful(Confirmed(okProof(req, ByteString("PURCHASE_OK", UTF_8), "task-pur")))
          override def query(req: Request, lastEvidence: Option[Evidence]): Future[Observation] =
            Future.successful(NotFound("unused"))
          override def validateEvidence(req: Request, obs: WithEvidence): Either[String, Unit] =
            evidenceValidator(req, obs)
        }

        override def stageConnector(area: String, stage: String): ExternalOperationPort = (area, stage) match {
          case ("recharge", "upload") =>
            new ExternalOperationPort {
              override val connectorId: String = "bank-2s"
              override val connectorVersion: String = "1"
              override def submit(req: Request): Future[Observation] = {
                uploadSubmits.incrementAndGet()
                val receipt = ByteString(s"sftp://eams/${req.operationKey}.txt#md5=deadbeef", UTF_8)
                Future.successful(Confirmed(okProof(req, receipt, "task-upload-1")))
              }
              override def query(req: Request, lastEvidence: Option[Evidence]): Future[Observation] =
                Future.successful(NotFound("unused"))
              override def validateEvidence(req: Request, obs: WithEvidence): Either[String, Unit] =
                evidenceValidator(req, obs)
            }
          case ("recharge", "notify_and_poll") =>
            new ExternalOperationPort {
              override val connectorId: String = "bank-2s"
              override val connectorVersion: String = "1"
              override def submit(req: Request): Future[Observation] = {
                notifySubmits.incrementAndGet()
                // Async EAMS ack: returns Accepted immediately, does NOT block waiting for SFTP response!
                val ev = Evidence(req.operationKey, req.fingerprint, req.ledgerEpoch, Some("task-eams-1"), ByteString("ACCEPTED", UTF_8))
                Future.successful(Accepted(ev))
              }
              override def query(req: Request, lastEvidence: Option[Evidence]): Future[Observation] = {
                val n = notifyQueries.incrementAndGet()
                val ev = Evidence(req.operationKey, req.fingerprint, req.ledgerEpoch, Some("task-eams-1"), ByteString("POLLING", UTF_8))
                if (n < 2) Future.successful(Running(ev))
                else Future.successful(Confirmed(okProof(req, ByteString("RECHARGE_OK", UTF_8), "task-eams-1")))
              }
              override def validateEvidence(req: Request, obs: WithEvidence): Either[String, Unit] =
                evidenceValidator(req, obs)
            }
          case _ => connector(area)
        }

        override def complete(m: BatchManifest, terminal: Terminal): Either[String, BatchCompletion] = terminal match {
          case Succeeded(res, _) =>
            val decisions = m.items.map { item =>
              val d: ItemDisposition = m.area match {
                case "recharge" => ItemDisposition.Route("purchase", "fund-1")
                case "purchase" => ItemDisposition.Completed(res.toVector)
              }
              ItemDecision(item.itemId, d)
            }
            Right(BatchCompletion(decisions, ResourceDisposition.Release(res.toVector)))
          case _ => Left("not succeeded")
        }
      }

      val host = new ShardedWorkflowHost(system, sharding, "bank-2stage-ns", program)
      val jobId = "job-2s"
      val job = host.job(jobId)
      assert(Await.result(job.ask[BatchProtocol.Reply](r =>
        BatchProtocol.Offer(0L, "acct-01", ByteString("1000.00", UTF_8), "recharge", "icbc", r)
      ), 5.seconds).isInstanceOf[BatchProtocol.Accepted])
      assert(Await.result(job.ask[BatchProtocol.Reply](r => BatchProtocol.CloseInput(r)), 5.seconds).isInstanceOf[BatchProtocol.Current])

      val drained = pollDrained(host, jobId)(v => v.phase == "Drained" && v.succeeded == 1 && v.failed == 0)
      assert(drained.items.head.phase == "Succeeded")
      assert(uploadSubmits.get() == 1, s"Stage 0 upload must run exactly once, got ${uploadSubmits.get()}")
      assert(notifySubmits.get() == 1, s"Stage 1 notify submit must run exactly once, got ${notifySubmits.get()}")
      assert(notifyQueries.get() >= 2, s"Stage 1 must asynchronously poll query >= 2 times, got ${notifyQueries.get()}")
      assert(observedPrevStageResult.get().startsWith("sftp://eams/") && observedPrevStageResult.get().endsWith("#md5=deadbeef"),
        s"Stage 1 must receive durable Stage 0 upload receipt, got '${observedPrevStageResult.get()}'")
    }
  }

  test("ShardedWorkflowHost: 2-stage network reset on stage 1 -> Blocked -> reconcile resumes ONLY stage 1 with zero re-upload and zero double-notify") {
    withClusterSystem("sharded-2stage-reconcile") { (system, sharding, ec) =>
      implicit val execCtx: ExecutionContext = ec
      implicit val timeout: Timeout = Timeout(5.seconds)

      val uploadSubmits = new AtomicInteger(0)
      val notifySubmits = new AtomicInteger(0)
      val notifyQueries = new AtomicInteger(0)
      val allowConfirm  = new AtomicBoolean(false)
      val savedTerminals = new ConcurrentHashMap[String, Succeeded]()

      val settings = BatchSettings(maxAcceptedItems = 10, maxActiveItems = 10, pollIntervalMillis = 50, callTimeoutMillis = 3000)
      val program = new WorkflowProgram {
        override val definition: BatchDefinition = BatchDefinition(
          "bank-2s-rec", "1",
          Vector(AreaDefinition("recharge", "1", BatchPolicy.single, Map("sftp-eams" -> 1), parallelism = 1, maxExecutions = 1)),
          settings
        )
        override val capacities: Map[String, Int] = Map("sftp-eams" -> 1)
        override val resourceEvidence: ResourceEvidenceValidator = permissiveProofValidator
        override def stages(area: String): Vector[String] = Vector("upload", "notify_and_poll")
        override def operation(m: BatchManifest): Request = stageOperation(m.area, "upload", m, ByteString.empty)
        override def stageOperation(area: String, stage: String, m: BatchManifest, prev: ByteString): Request =
          Request(s"${m.batchId}/$stage", s"${m.batchId}:$stage", stage, "bank-rec", "1", "ledger-1",
            if (prev.nonEmpty) prev else BatchCodec.manifestToBytes(m), Some(m.reservationId))
        override def connector(area: String): ExternalOperationPort = stageConnector(area, "upload")
        override def stageConnector(area: String, stage: String): ExternalOperationPort = stage match {
          case "upload" =>
            new ExternalOperationPort {
              override val connectorId: String = "bank-rec"
              override val connectorVersion: String = "1"
              override def submit(req: Request): Future[Observation] = {
                uploadSubmits.incrementAndGet()
                Future.successful(Confirmed(okProof(req, ByteString("uploaded-ok", UTF_8), "task-u1")))
              }
              override def query(req: Request, lastEvidence: Option[Evidence]): Future[Observation] =
                Future.successful(NotFound("unused"))
              override def validateEvidence(req: Request, obs: WithEvidence): Either[String, Unit] =
                evidenceValidator(req, obs)
            }
          case "notify_and_poll" =>
            new ExternalOperationPort {
              override val connectorId: String = "bank-rec"
              override val connectorVersion: String = "1"
              override def submit(req: Request): Future[Observation] = {
                notifySubmits.incrementAndGet()
                savedTerminals.putIfAbsent(req.operationKey, okProof(req, ByteString("settled-ok", UTF_8), "task-n1"))
                Future.successful(Unknown("TCP reset after bank accepted notification"))
              }
              override def query(req: Request, lastEvidence: Option[Evidence]): Future[Observation] = {
                notifyQueries.incrementAndGet()
                if (!allowConfirm.get()) Future.successful(Unknown("bank query down"))
                else Future.successful(Confirmed(savedTerminals.get(req.operationKey)))
              }
              override def validateEvidence(req: Request, obs: WithEvidence): Either[String, Unit] =
                evidenceValidator(req, obs)
            }
        }
        override def complete(m: BatchManifest, terminal: Terminal): Either[String, BatchCompletion] = terminal match {
          case Succeeded(res, _) =>
            Right(BatchCompletion(m.items.map(i => ItemDecision(i.itemId, ItemDisposition.Completed(res.toVector))),
              ResourceDisposition.Release(res.toVector)))
          case _ => Left("not succeeded")
        }
      }

      val host = new ShardedWorkflowHost(system, sharding, "bank-2s-rec-ns", program)
      val jobId = "job-rec"
      val job = host.job(jobId)
      assert(Await.result(job.ask[BatchProtocol.Reply](r =>
        BatchProtocol.Offer(0L, "acct-rec", ByteString("500.00", UTF_8), "recharge", "icbc", r)
      ), 5.seconds).isInstanceOf[BatchProtocol.Accepted])
      assert(Await.result(job.ask[BatchProtocol.Reply](r => BatchProtocol.CloseInput(r)), 5.seconds).isInstanceOf[BatchProtocol.Current])

      val blockedView = pollDrained(host, jobId)(v =>
        v.batches.exists(_.area == "recharge") && notifyQueries.get() >= 2
      )
      assert(uploadSubmits.get() == 1)
      assert(notifySubmits.get() == 1)

      allowConfirm.set(true)
      val batchId = blockedView.batches.head.batchId
      assert(Await.result(host.reconcile(jobId, batchId), 10.seconds).isInstanceOf[BatchProtocol.Current])

      val drained = pollDrained(host, jobId)(v => v.phase == "Drained" && v.succeeded == 1 && v.failed == 0)
      assert(drained.items.head.phase == "Succeeded")
      assert(uploadSubmits.get() == 1, s"Stage 0 must NEVER re-upload on reconcile, got ${uploadSubmits.get()}")
      assert(notifySubmits.get() == 1, s"Stage 1 must NEVER double-notify on reconcile, got ${notifySubmits.get()}")
      assert(notifyQueries.get() >= 3)
    }
  }

  test("ShardedWorkflowHost: domain-agnostic Fab 2-stage litho (recipe_load -> expose_and_poll) + Carry/retainCarried + rework loop") {
    withClusterSystem("sharded-fab-2stage") { (system, sharding, ec) =>
      implicit val execCtx: ExecutionContext = ec
      implicit val timeout: Timeout = Timeout(5.seconds)

      val recipeLoads = new AtomicInteger(0)
      val exposes     = new AtomicInteger(0)
      val exposePrev  = new AtomicReference[String]("")

      val settings = BatchSettings(maxAcceptedItems = 10, maxActiveItems = 10, pollIntervalMillis = 50, callTimeoutMillis = 3000)
      val program = new WorkflowProgram {
        override val definition: BatchDefinition = BatchDefinition(
          "fab-2stage", "1",
          Vector(
            AreaDefinition("transport-in", "1", BatchPolicy.single, Map("amhs" -> 1, "litho-port1" -> 1), parallelism = 1, maxExecutions = 1),
            AreaDefinition("litho",        "1", BatchPolicy.single, Map("litho-tool" -> 1),               parallelism = 1, maxExecutions = 1),
            AreaDefinition("measure",      "1", BatchPolicy.single, Map("cd-sem" -> 1),                   parallelism = 1, maxExecutions = 2),
            AreaDefinition("rework",       "1", BatchPolicy.single, Map("strip-tool" -> 1),               parallelism = 1, maxExecutions = 1),
            AreaDefinition("unload",       "1", BatchPolicy.single, Map("amhs" -> 1),                     parallelism = 1, maxExecutions = 1)
          ),
          settings
        )
        override val capacities: Map[String, Int] = Map("amhs" -> 1, "litho-port1" -> 1, "litho-tool" -> 1, "cd-sem" -> 1, "strip-tool" -> 1)
        override val resourceEvidence: ResourceEvidenceValidator = permissiveProofValidator

        override def stages(area: String): Vector[String] =
          if (area == "litho") Vector("recipe_load", "expose_and_poll") else super.stages(area)

        override def operation(m: BatchManifest): Request = Request(
          m.operationKey, s"${m.area}:${m.items.head.itemId}:${m.items.head.execution}", "execute",
          "fab", "1", "mes-1", BatchCodec.manifestToBytes(m), Some(m.reservationId)
        )

        override def stageOperation(area: String, stage: String, m: BatchManifest, prev: ByteString): Request = {
          if (area == "litho" && stage == "expose_and_poll") exposePrev.set(prev.utf8String)
          Request(s"${m.batchId}/$stage", s"$area:$stage:${m.items.head.itemId}", stage,
            "fab", "1", "mes-1", if (prev.nonEmpty) prev else BatchCodec.manifestToBytes(m), Some(m.reservationId))
        }

        override def connector(area: String): ExternalOperationPort = new ExternalOperationPort {
          override val connectorId: String = "fab"
          override val connectorVersion: String = "1"
          override def submit(req: Request): Future[Observation] = {
            val m = BatchCodec.manifestFromBytes(req.payload)
            val outcome = if (area == "measure" && m.items.head.execution == 0) "REWORK" else "SUCCESS"
            Future.successful(Confirmed(okProof(req, ByteString(outcome, UTF_8), s"fab-$area")))
          }
          override def query(req: Request, lastEvidence: Option[Evidence]): Future[Observation] =
            Future.successful(NotFound("unused"))
          override def validateEvidence(req: Request, obs: WithEvidence): Either[String, Unit] =
            evidenceValidator(req, obs)
        }

        override def stageConnector(area: String, stage: String): ExternalOperationPort = (area, stage) match {
          case ("litho", "recipe_load") =>
            new ExternalOperationPort {
              override val connectorId: String = "fab"
              override val connectorVersion: String = "1"
              override def submit(req: Request): Future[Observation] = {
                recipeLoads.incrementAndGet()
                Future.successful(Confirmed(okProof(req, ByteString("RECIPE-EUV-7NM-LOADED", UTF_8), "task-rcp")))
              }
              override def query(req: Request, lastEvidence: Option[Evidence]): Future[Observation] =
                Future.successful(NotFound("unused"))
              override def validateEvidence(req: Request, obs: WithEvidence): Either[String, Unit] =
                evidenceValidator(req, obs)
            }
          case ("litho", "expose_and_poll") =>
            new ExternalOperationPort {
              override val connectorId: String = "fab"
              override val connectorVersion: String = "1"
              override def submit(req: Request): Future[Observation] = {
                exposes.incrementAndGet()
                Future.successful(Confirmed(okProof(req, ByteString("SUCCESS", UTF_8), "task-exp")))
              }
              override def query(req: Request, lastEvidence: Option[Evidence]): Future[Observation] =
                Future.successful(NotFound("unused"))
              override def validateEvidence(req: Request, obs: WithEvidence): Either[String, Unit] =
                evidenceValidator(req, obs)
            }
          case _ => connector(area)
        }

        override def complete(m: BatchManifest, terminal: Terminal): Either[String, BatchCompletion] = terminal match {
          case Succeeded(res, _) =>
            val item = m.items.head
            val outcome = res.utf8String
            val disp: ItemDisposition = (m.area, outcome) match {
              case ("transport-in", "SUCCESS") => ItemDisposition.Route("litho", item.compatibilityKey)
              case ("litho", "SUCCESS")        => ItemDisposition.Route("measure", item.compatibilityKey)
              case ("measure", "REWORK")       => ItemDisposition.Route("rework", item.compatibilityKey)
              case ("rework", "SUCCESS")       => ItemDisposition.Route("measure", item.compatibilityKey)
              case ("measure", "SUCCESS")      => ItemDisposition.Route("unload", item.compatibilityKey)
              case ("unload", "SUCCESS")       => ItemDisposition.Completed(res.toVector)
              case other                       => ItemDisposition.Failed(s"unexpected:$other")
            }
            val resource: ResourceDisposition = m.area match {
              case "transport-in" =>
                ResourceDisposition.Carry(s"${m.jobId}/port/${item.itemId}", s"${m.jobId}/foup/${item.itemId}",
                  Map("litho-port1" -> 1), res.toVector)
              case _ =>
                ResourceDisposition.Release(res.toVector)
            }
            Right(BatchCompletion(Vector(ItemDecision(item.itemId, disp)), resource,
              retainCarried = Set("litho", "measure", "rework")(m.area)))
          case _ => Left("not succeeded")
        }
      }

      val host = new ShardedWorkflowHost(system, sharding, "fab-2stage-ns", program)
      val jobId = "fab-lot-01"
      val job = host.job(jobId)
      assert(Await.result(job.ask[BatchProtocol.Reply](r =>
        BatchProtocol.Offer(0L, "foup-01", ByteString("wafer-7nm", UTF_8), "transport-in", "recipe-a", r)
      ), 5.seconds).isInstanceOf[BatchProtocol.Accepted])
      assert(Await.result(job.ask[BatchProtocol.Reply](r => BatchProtocol.CloseInput(r)), 5.seconds).isInstanceOf[BatchProtocol.Current])

      val drained = pollDrained(host, jobId)(v => v.phase == "Drained" && v.succeeded == 1 && v.failed == 0)
      val item = drained.items.head
      assert(item.phase == "Succeeded")
      assert(item.executions == Map("transport-in" -> 1, "litho" -> 1, "measure" -> 2, "rework" -> 1, "unload" -> 1))
      assert(recipeLoads.get() == 1 && exposes.get() == 1)
      assert(exposePrev.get() == "RECIPE-EUV-7NM-LOADED")

      // Verify litho-port1 physical occupancy was released cleanly upon unload
      val portStatus = Await.result(
        host.resourceDomain.ask[ResourceProtocol.Reply](r => ResourceProtocol.Query(s"$jobId/port/foup-01", r)),
        5.seconds
      )
      assert(portStatus == ResourceProtocol.Released(s"$jobId/port/foup-01"), s"Expected litho-port1 released, got $portStatus")
    }
  }

  test("WorkflowStageRuntime & local WorkflowHost: reject invalid stage declarations and execute 2-stage areas identically") {
    withClusterSystem("local-2stage-parity") { (system, sharding, ec) =>
      implicit val execCtx: ExecutionContext = ec
      implicit val timeout: Timeout = Timeout(5.seconds)
      implicit val scheduler: akka.actor.typed.Scheduler = system.scheduler
      import akka.actor.typed.scaladsl.AskPattern._

      def badProgram(badStages: Vector[String]): WorkflowProgram = new WorkflowProgram {
        override val definition: BatchDefinition = BatchDefinition("bad", "1",
          Vector(AreaDefinition("a1", "1", BatchPolicy.single, Map("r" -> 1))))
        override val capacities: Map[String, Int] = Map("r" -> 1)
        override val resourceEvidence: ResourceEvidenceValidator = permissiveProofValidator
        override def stages(area: String): Vector[String] = badStages
        override def operation(m: BatchManifest): Request = Request(m.operationKey, "e", "execute", "c", "1", "l", ByteString.empty)
        override def connector(area: String): ExternalOperationPort = null
        override def complete(m: BatchManifest, t: Terminal): Either[String, BatchCompletion] = Left("unused")
      }

      Vector(Vector.empty, Vector("dup", "dup"), Vector("bad/slash"), Vector("bad|pipe"), Vector("bad:colon")).foreach { s =>
        intercept[IllegalArgumentException](new ShardedWorkflowHost(system, sharding, "bad-ns", badProgram(s)))
        intercept[IllegalArgumentException](new WorkflowHost(system, "bad-ns", badProgram(s)))
      }

      val s0 = new AtomicInteger(0)
      val s1 = new AtomicInteger(0)
      val localProg = new WorkflowProgram {
        override val definition: BatchDefinition = BatchDefinition("local-2s", "1",
          Vector(AreaDefinition("step", "1", BatchPolicy.single, Map("r" -> 1), parallelism = 1, maxExecutions = 1)),
          BatchSettings(maxAcceptedItems = 10, maxActiveItems = 10, pollIntervalMillis = 50, callTimeoutMillis = 3000))
        override val capacities: Map[String, Int] = Map("r" -> 1)
        override val resourceEvidence: ResourceEvidenceValidator = permissiveProofValidator
        override def stages(area: String): Vector[String] = Vector("prepare", "finalize")
        override def operation(m: BatchManifest): Request = stageOperation(m.area, "prepare", m, ByteString.empty)
        override def stageOperation(area: String, stage: String, m: BatchManifest, prev: ByteString): Request =
          Request(s"${m.batchId}/$stage", s"${m.batchId}:$stage", stage, "loc", "1", "l1",
            if (prev.nonEmpty) prev else BatchCodec.manifestToBytes(m), Some(m.reservationId))
        override def connector(area: String): ExternalOperationPort = stageConnector(area, "prepare")
        override def stageConnector(area: String, stage: String): ExternalOperationPort = new ExternalOperationPort {
          override val connectorId: String = "loc"
          override val connectorVersion: String = "1"
          override def submit(req: Request): Future[Observation] = {
            val out = if (stage == "prepare") { s0.incrementAndGet(); "prep-ok" } else { s1.incrementAndGet(); s"fin:${req.payload.utf8String}" }
            Future.successful(Confirmed(okProof(req, ByteString(out, UTF_8), s"t-$stage")))
          }
          override def query(req: Request, lastEvidence: Option[Evidence]): Future[Observation] =
            Future.successful(NotFound("unused"))
          override def validateEvidence(req: Request, obs: WithEvidence): Either[String, Unit] =
            evidenceValidator(req, obs)
        }
        override def complete(m: BatchManifest, t: Terminal): Either[String, BatchCompletion] = t match {
          case Succeeded(res, _) =>
            Right(BatchCompletion(m.items.map(i => ItemDecision(i.itemId, ItemDisposition.Completed(res.toVector))),
              ResourceDisposition.Release(res.toVector)))
          case _ => Left("err")
        }
      }

      val localHost = new WorkflowHost(system, "local-2s-ns", localProg)
      val job = localHost.job("j-local")
      assert(Await.result(job.ask[BatchProtocol.Reply](r => BatchProtocol.Offer(0L, "i1", ByteString("x", UTF_8), "step", "k", r)), 5.seconds).isInstanceOf[BatchProtocol.Accepted])
      assert(Await.result(job.ask[BatchProtocol.Reply](r => BatchProtocol.CloseInput(r)), 5.seconds).isInstanceOf[BatchProtocol.Current])

      val deadline = System.currentTimeMillis() + 15000L
      var drained: BatchProtocol.View = null
      while (System.currentTimeMillis() < deadline && (drained == null || drained.phase != "Drained")) {
        Await.result(job.ask[BatchProtocol.Reply](r => BatchProtocol.Get(r, -1L, 10)), 5.seconds) match {
          case BatchProtocol.Current(v) => drained = v
          case _ => ()
        }
        Thread.sleep(50L)
      }
      assert(drained != null && drained.phase == "Drained" && drained.succeeded == 1)
      assert(s0.get() == 1 && s1.get() == 1)
      assert(drained.items.head.result.utf8String == "fin:prep-ok")
    }
  }
}

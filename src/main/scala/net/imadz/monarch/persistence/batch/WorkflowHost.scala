package net.imadz.monarch.persistence.batch

import akka.actor.typed.{ActorRef, ActorSystem, Behavior}
import akka.persistence.typed.PersistenceId
import akka.actor.typed.scaladsl.AskPattern._
import akka.util.{ByteString, Timeout}
import net.imadz.monarch.persistence._
import net.imadz.monarch.persistence.delivery.{DeliveryProtocol, DeliverySettings, PersistentInbox}
import net.imadz.monarch.persistence.operation.{ExternalOperationPort, OperationProtocol, OperationSettings, PersistentOperation}
import net.imadz.monarch.persistence.resource.{ResourceCoordinator, ResourceEvidenceValidator, ResourceProtocol, ResourceSettings}
import net.imadz.monarch.persistence.workflow._

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64
import java.util.concurrent.{ConcurrentHashMap, Semaphore}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._

/** Host-owned business mapping. The runtime supplies all durable control protocols. */
trait WorkflowProgram {
  def definition: BatchDefinition
  def capacities: Map[String, Int]
  def resourceEvidence: ResourceEvidenceValidator
  def connector(area: String): ExternalOperationPort
  def operation(manifest: BatchManifest): OperationProtocol.Request
  def complete(manifest: BatchManifest, terminal: OperationProtocol.Terminal): Either[String, BatchCompletion]
  def verifyRoute(item: Item, area: String): Either[String, Unit] = Left("no verification route registered")

  /** Ordered durable stages executed inside PersistentMonarch.managedBehavior for `area`.
    * Default is single-stage `Vector("execute")`, preserving 0.3.0 semantics identically.
    * Domain programs may declare multiple stages (e.g., `Vector("upload", "notify_and_poll")`
    * or `Vector("recipe_load", "expose_and_poll")`) so each external I/O boundary gets its
    * own PersistentMonarch StageDone checkpoint and dedicated PersistentOperation identity.
    */
  def stages(area: String): Vector[String] = WorkflowStageRuntime.DefaultStages

  /** ExternalOperationPort bound to `(area, stage)`. Defaults to `connector(area)`. */
  def stageConnector(area: String, stage: String): ExternalOperationPort = connector(area)

  /** External operation request for `(area, stage)`.
    * For the single-stage default (`stages(area) == Vector("execute")`), delegates to `operation(manifest)`.
    * For multi-stage areas, `previousStageResult` carries the durable ByteString output of the
    * immediately preceding stage (or `ByteString.empty` on stage 0).
    */
  def stageOperation(
      area: String,
      stage: String,
      manifest: BatchManifest,
      previousStageResult: ByteString
  ): OperationProtocol.Request = operation(manifest)
}

/** Shared stateless multi-stage runtime helpers used by both local [[WorkflowHost]]
  * and cluster-sharded [[ShardedWorkflowHost]]. Zero mutable host state is required
  * to decode intermediate stage checkpoints or reconstruct operation keys on recovery.
  */
private[batch] object WorkflowStageRuntime {
  val DefaultStages: Vector[String] = Vector("execute")

  def validatedStages(program: WorkflowProgram, area: String): Vector[String] = {
    require(program.definition.byId.contains(area), s"unregistered workflow area: $area")
    val stageList = program.stages(area)
    require(
      stageList != null && stageList.nonEmpty && stageList.size <= 32 && stageList.distinct.size == stageList.size,
      s"area $area must declare 1..32 unique stages"
    )
    stageList.foreach { stage =>
      require(
        stage != null && stage.nonEmpty && !stage.contains("/") && !stage.contains("|") && !stage.contains(":"),
        s"invalid stage name '$stage' in area $area"
      )
    }
    stageList
  }

  def runDefinition(program: WorkflowProgram, area: String): RunDefinition[String] =
    RunDefinition[String](
      program.definition.id + "/" + area,
      program.definition.version,
      "batch-codec-1",
      validatedStages(program, area)
    )

  def operationKeyFor(batchId: String, stage: String): String = batchId + "/" + stage

  def stageFromOperationKey(operationKey: String): String = {
    val slash = operationKey.lastIndexOf('/')
    require(slash > 0 && slash < operationKey.length - 1, s"malformed workflow operationKey: $operationKey")
    operationKey.substring(slash + 1)
  }

  def encodeIntermediate(manifestBytes: ByteString, stageResult: ByteString): ByteString = {
    val header = ByteBuffer.allocate(4).putInt(manifestBytes.size).array()
    ByteString.fromArrayUnsafe(header) ++ manifestBytes ++ stageResult
  }

  def decodeStageInput(stageIndex: Int, state: ByteString): (BatchManifest, ByteString) = {
    if (stageIndex == 0) {
      (BatchCodec.manifestFromBytes(state), ByteString.empty)
    } else {
      require(state.size >= 4, "corrupted intermediate workflow stage checkpoint")
      val manifestLen = ByteBuffer.wrap(state.take(4).toArray).getInt
      require(manifestLen > 0 && 4 + manifestLen <= state.size, "invalid intermediate manifest length")
      val manifestBytes = state.slice(4, 4 + manifestLen)
      val prevResult = state.drop(4 + manifestLen)
      (BatchCodec.manifestFromBytes(manifestBytes), prevResult)
    }
  }

  def buildInterpreter(
      area: String,
      stages: Vector[String],
      program: WorkflowProgram
  )(implicit ec: ExecutionContext): (String, ByteString, ManagedStageScope) => Future[ByteString] = {
    val isSingleDefault = stages == DefaultStages
    (stage: String, state: ByteString, scope: ManagedStageScope) => {
      val idx = stages.indexOf(stage)
      if (idx < 0) Future.failed(new IllegalArgumentException(s"unknown stage '$stage' for area '$area'"))
      else {
        val (manifest, prevResult) = decodeStageInput(idx, state)
        val request =
          if (isSingleDefault) program.operation(manifest)
          else program.stageOperation(area, stage, manifest, prevResult)
        val expectedKey = operationKeyFor(manifest.batchId, stage)
        if (request.operationKey != expectedKey || request.stepId != stage) {
          Future.failed(new IllegalArgumentException(
            s"unstable workflow operation identity for area=$area stage=$stage (expected key=$expectedKey)"
          ))
        } else {
          scope.awaitTerminal(request).flatMap { terminal =>
            if (idx < stages.size - 1) {
              Future.successful(encodeIntermediate(BatchCodec.manifestToBytes(manifest), terminal.result))
            } else {
              program.complete(manifest, terminal) match {
                case Right(completion) => Future.successful(BatchCodec.completionToBytes(completion))
                case Left(reason)      => Future.failed(new IllegalArgumentException(reason))
              }
            }
          }
        }
      }
    }
  }

  def reconcileStageOperations(
      batchId: String,
      area: String,
      stages: Vector[String],
      getOp: (String, String, String) => Future[OperationProtocol.Reply],
      reconcileOp: (String, String, String) => Future[OperationProtocol.Reply]
  )(implicit ec: ExecutionContext): Future[Option[String]] = {
    def loop(remaining: Vector[String]): Future[Option[String]] =
      if (remaining.isEmpty) Future.successful(None)
      else {
        val stage = remaining.head
        val tail = remaining.tail
        val key = operationKeyFor(batchId, stage)
        getOp(area, stage, key).flatMap {
          case OperationProtocol.Current(v) if v.phase == OperationProtocol.Phase.Blocked =>
            reconcileOp(area, stage, key).flatMap {
              case OperationProtocol.Rejected(_, reason) => Future.successful(Some(reason))
              case OperationProtocol.Current(rv) if rv.phase == OperationProtocol.Phase.RecoveryBlocked =>
                Future.successful(Some(rv.reason.getOrElse("operation recovery blocked")))
              case _ => loop(tail)
            }
          case OperationProtocol.Current(v) if v.phase == OperationProtocol.Phase.RecoveryBlocked =>
            Future.successful(Some(v.reason.getOrElse("operation recovery blocked")))
          case OperationProtocol.Rejected(_, reason) =>
            Future.successful(Some(reason))
          case _ =>
            loop(tail)
        }
      }
    loop(stages)
  }

  def encodeSegment(raw: String): String =
    Base64.getUrlEncoder.withoutPadding().encodeToString(raw.getBytes(UTF_8))

  def decodeSegment(encoded: String): String =
    new String(Base64.getUrlDecoder.decode(encoded), UTF_8)
}

/** Local bootstrap for a bounded workflow. Stable namespaces make each cache disposable;
  * journals, not actor maps, own job/operation/child results. One instance owns a namespace.
  * For clustered/multi-JVM deployments, use [[ShardedWorkflowHost]].
  */
final class WorkflowHost(system: ActorSystem[_], namespace: String, program: WorkflowProgram,
    maxJobs: Int = 32, maxChildren: Int = 10000)(implicit ec: ExecutionContext) {
  require(namespace.nonEmpty && maxJobs > 0 && maxChildren > 0, "bounded workflow host identity required")
  private val stagesByArea: Map[String, Vector[String]] =
    program.definition.areas.map(a => a.id -> WorkflowStageRuntime.validatedStages(program, a.id)).toMap
  private val lock = new Object
  private val jobs = new ConcurrentHashMap[String, ActorRef[BatchProtocol.Command]]()
  private val deliveries = new ConcurrentHashMap[String, ActorRef[DeliveryProtocol.Command]]()
  private val runs = new ConcurrentHashMap[String, ActorRef[PersistentMonarch.Command[ByteString]]]()
  private val operations = new ConcurrentHashMap[String, ActorRef[OperationProtocol.Command]]()
  private val reconciliations = new Semaphore(maxJobs)
  private val operationSettings = OperationSettings.fromConfig(system.settings.config)
  private val deliverySettings = DeliverySettings.fromConfig(system.settings.config)
  private implicit val scheduler: akka.actor.typed.Scheduler = system.scheduler
  private implicit val queryTimeout: Timeout = Timeout(5.seconds)
  private def actorName(kind: String, id: String): String = kind + "-" + ProtocolDigest.sha256(ByteString(namespace + "|" + id)).take(32)
  private def pid(kind: String, id: String): PersistenceId = PersistenceId.ofUniqueId(namespace + "|" + kind + "|" + id)
  private def unique[K, V](cache: ConcurrentHashMap[K, V], key: K, limit: Int)(create: => V): V = lock.synchronized {
    Option(cache.get(key)).getOrElse {
      require(cache.size < limit, "workflow host active identity limit reached; use a new bounded host namespace")
      val created = create
      cache.put(key, created)
      created
    }
  }
  private val resource = system.systemActorOf(ResourceCoordinator.behavior(pid("resource", "domain"), program.capacities,
    program.resourceEvidence, ResourceSettings.fromConfig(system.settings.config)), actorName("resources", "domain"))
  private def operation(key: String, area: String, stage: String): ActorRef[OperationProtocol.Command] =
    unique(operations, key, maxChildren) {
      require(stagesByArea.get(area).exists(_.contains(stage)), s"unregistered operation area/stage: $area/$stage")
      system.systemActorOf(
        PersistentOperation.behavior(pid("operation", key), key, program.stageConnector(area, stage), operationSettings),
        actorName("operation", key)
      )
    }
  private val managedByArea: Map[String, ManagedOperations] = stagesByArea.keys.map { area =>
    area -> new ManagedOperations(key => operation(key, area, WorkflowStageRuntime.stageFromOperationKey(key)))
  }.toMap
  private val codec = StateCodec[ByteString](_.toArray, bytes => ByteString.fromArray(bytes))
  private def runDefinition(area: String): RunDefinition[String] = WorkflowStageRuntime.runDefinition(program, area)
  private val runPort = RunSubmissionPort(submission => unique(runs, submission.runId, maxChildren) {
    val manifest = BatchCodec.manifestFromBytes(submission.initialState)
    require(manifest.runId == submission.runId, "submission manifest/run identity mismatch")
    val stages = stagesByArea(manifest.area)
    val behavior: Behavior[PersistentMonarch.Command[ByteString]] = PersistentMonarch.managedBehavior(
      pid("run", submission.runId),
      runDefinition(manifest.area),
      WorkflowStageRuntime.buildInterpreter(manifest.area, stages, program),
      codec,
      managedByArea(manifest.area)
    )
    system.systemActorOf(behavior, actorName("run", submission.runId))
  }.narrow[RunProtocol.Request])
  private def delivery(id: String): ActorRef[DeliveryProtocol.Command] = unique(deliveries, id, maxChildren) {
    system.systemActorOf(PersistentInbox.behavior(pid("delivery", id), id, runPort, deliverySettings), actorName("delivery", id))
  }
  private val execution = new BatchExecutionPort {
    override def prepare(manifest: BatchManifest, grant: ResourceProtocol.Grant): Either[String, RunSubmission] = {
      val d = runDefinition(manifest.area)
      Right(RunSubmission(manifest.runId, d.id, d.version, d.codecVersion, BatchCodec.manifestToBytes(manifest)))
    }
    override def classify(manifest: BatchManifest, result: ByteString): Either[String, BatchCompletion] =
      Right(BatchCodec.completionFromBytes(result))
    override def verifyRoute(item: Item, area: String): Either[String, Unit] = program.verifyRoute(item, area)
  }
  def job(jobId: String): ActorRef[BatchProtocol.Command] = unique(jobs, jobId, maxJobs) {
    system.systemActorOf(BatchCoordinator.behavior(pid("job", jobId), jobId, program.definition, resource, delivery, execution),
      actorName("job", jobId))
  }
  /** One explicit, bounded operator action. Polling never calls this method. It
    * queries/reconciles only the original operation(s), then wakes the durable inbox
    * and job as needed. No result is invented and no identity or budget is reset.
    */
  def reconcile(jobId: String, batchId: String): Future[BatchProtocol.Reply] = {
    if (!reconciliations.tryAcquire()) Future.successful(BatchProtocol.Rejected("workflow reconciliation capacity reached"))
    else {
      val result = try {
        val coordinator = job(jobId)
        def current(): Future[BatchProtocol.Reply] = coordinator.ask[BatchProtocol.Reply](BatchProtocol.Get(_))
        current().flatMap {
          case BatchProtocol.Current(view) => view.batches.find(_.batchId == batchId) match {
            case None => Future.successful(BatchProtocol.Rejected("batch is not active in this committed job"))
            case Some(batch) if batch.deliveryId.isEmpty ||
                Set("ReleasingCarried", "Releasing", "Settling")(batch.phase) =>
              if (batch.phase == "Blocked") coordinator.ask[BatchProtocol.Reply](BatchProtocol.Reconcile(batchId, _))
              else current()
            case Some(batch) =>
              val stages = stagesByArea(batch.area)
              val reconciledOperation = WorkflowStageRuntime.reconcileStageOperations(
                batchId = batchId,
                area = batch.area,
                stages = stages,
                getOp = (a, st, key) => operation(key, a, st).ask[OperationProtocol.Reply](OperationProtocol.Get(key, _)),
                reconcileOp = (a, st, key) => operation(key, a, st).ask[OperationProtocol.Reply](OperationProtocol.Reconcile(key, _))
              )
              reconciledOperation.flatMap {
                case Some(reason) => Future.successful(BatchProtocol.Rejected(reason))
                case None => current().flatMap {
                  case BatchProtocol.Current(v) if v.batches.exists(b => b.batchId == batchId && b.phase == "Blocked") =>
                    coordinator.ask[BatchProtocol.Reply](BatchProtocol.Reconcile(batchId, _))
                  case response @ BatchProtocol.Current(v) if !v.batches.exists(_.batchId == batchId) => Future.successful(response)
                  case response => Option(deliveries.get(batchId + "/delivery")) match {
                    case None => Future.successful(response) // Recovery may still be registering the committed child.
                    case Some(ref) => ref.ask[DeliveryProtocol.Reply](DeliveryProtocol.Get(batchId + "/delivery", _)).flatMap {
                      case DeliveryProtocol.Current(v) if v.phase == "Blocked" =>
                        ref.ask[DeliveryProtocol.Reply](DeliveryProtocol.Reconcile(batchId + "/delivery", _)).flatMap {
                          case DeliveryProtocol.Rejected(_, reason) => Future.successful(BatchProtocol.Rejected(reason))
                          case _ => current()
                        }
                      case _ => current()
                    }
                  }
                }
              }
          }
          case other => Future.successful(other)
        }
      } catch { case scala.util.control.NonFatal(ex) => Future.failed(ex) }
      result.andThen { case _ => reconciliations.release() }
    }
  }

  def resourceDomain: ActorRef[ResourceProtocol.Command] = resource
}

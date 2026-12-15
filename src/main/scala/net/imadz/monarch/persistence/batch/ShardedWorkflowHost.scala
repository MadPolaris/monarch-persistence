package net.imadz.monarch.persistence.batch

import akka.actor.typed.{ActorRef, ActorSystem, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.cluster.sharding.typed.scaladsl.{ClusterSharding, Entity, EntityRef, EntityTypeKey}
import akka.persistence.typed.PersistenceId
import akka.util.{ByteString, Timeout}
import net.imadz.monarch.persistence._
import net.imadz.monarch.persistence.delivery.{DeliveryProtocol, DeliverySettings, PersistentInbox}
import net.imadz.monarch.persistence.operation.{OperationProtocol, OperationSettings, PersistentOperation}
import net.imadz.monarch.persistence.resource.{ResourceCoordinator, ResourceProtocol, ResourceSettings}
import net.imadz.monarch.persistence.workflow._

import java.util.concurrent.Semaphore
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._

/** ClusterSharding-backed bootstrap for a bounded Monarch R2 workflow.
  *
  * All 5 durable EventSourcedBehavior entity families (ResourceCoordinator, PersistentOperation,
  * PersistentMonarch.managedBehavior, PersistentInbox, BatchCoordinator) are registered directly
  * on Akka ClusterSharding with zero unbounded in-memory actor maps. Every cross-node command is
  * encoded with Monarch's existing Protobuf wire serializers (no Java serialization), and cold
  * entity recovery on any cluster node reconstructs its area/stage/connector deterministically
  * from the entityId and journal alone.
  *
  * Enable `akka.cluster.sharding.remember-entities = on` in cluster config for automatic failover
  * wakeup of in-flight jobs/operations after node crashes.
  */
final class ShardedWorkflowHost(
    system: ActorSystem[_],
    sharding: ClusterSharding,
    val namespace: String,
    program: WorkflowProgram,
    maxConcurrentReconciliations: Int = 32
)(implicit ec: ExecutionContext) {
  require(namespace != null && namespace.nonEmpty, "sharded workflow host namespace is required")
  require(system != null && sharding != null && program != null, "system, sharding and program are required")
  require(maxConcurrentReconciliations > 0, "maxConcurrentReconciliations must be positive")

  private val stagesByArea: Map[String, Vector[String]] =
    program.definition.areas.map(a => a.id -> WorkflowStageRuntime.validatedStages(program, a.id)).toMap
  private val reconciliations = new Semaphore(maxConcurrentReconciliations)
  private val operationSettings = OperationSettings.fromConfig(system.settings.config)
  private val deliverySettings = DeliverySettings.fromConfig(system.settings.config)
  private val resourceSettings = ResourceSettings.fromConfig(system.settings.config)
  private implicit val queryTimeout: Timeout = Timeout(5.seconds)

  private def pid(kind: String, id: String): PersistenceId =
    PersistenceId.ofUniqueId(namespace + "|" + kind + "|" + id)

  private def routerActorName(kind: String, suffix: String): String =
    s"sharded-wf-$kind-" + ProtocolDigest.sha256(ByteString(namespace + "|" + kind + "|" + suffix)).take(24)

  val ResourceEntityKey: EntityTypeKey[ResourceProtocol.Command] =
    EntityTypeKey[ResourceProtocol.Command](s"$namespace-monarch-resource")

  val OperationEntityKey: EntityTypeKey[OperationProtocol.Command] =
    EntityTypeKey[OperationProtocol.Command](s"$namespace-monarch-operation")

  val RunEntityKey: EntityTypeKey[RunProtocol.Request] =
    EntityTypeKey[RunProtocol.Request](s"$namespace-monarch-run")

  val DeliveryEntityKey: EntityTypeKey[DeliveryProtocol.Command] =
    EntityTypeKey[DeliveryProtocol.Command](s"$namespace-monarch-delivery")

  val JobEntityKey: EntityTypeKey[BatchProtocol.Command] =
    EntityTypeKey[BatchProtocol.Command](s"$namespace-monarch-job")

  private[batch] def encodeOperationEntityId(area: String, stage: String, operationKey: String): String =
    s"${WorkflowStageRuntime.encodeSegment(area)}:${WorkflowStageRuntime.encodeSegment(stage)}:$operationKey"

  private[batch] def decodeOperationEntityId(entityId: String): (String, String, String) = {
    val parts = entityId.split(":", 3)
    require(parts.length == 3, s"malformed sharded operation entityId: $entityId")
    (WorkflowStageRuntime.decodeSegment(parts(0)), WorkflowStageRuntime.decodeSegment(parts(1)), parts(2))
  }

  private[batch] def encodeRunEntityId(area: String, runId: String): String =
    s"${WorkflowStageRuntime.encodeSegment(area)}:$runId"

  private[batch] def decodeRunEntityId(entityId: String): (String, String) = {
    val parts = entityId.split(":", 2)
    require(parts.length == 2, s"malformed sharded run entityId: $entityId")
    (WorkflowStageRuntime.decodeSegment(parts(0)), parts(1))
  }

  private val codec: StateCodec[ByteString] =
    StateCodec[ByteString](_.toArray, bytes => ByteString.fromArray(bytes))

  // Bounded stateless forwarder actors (1 resource + 1 delivery + 1 per area <= 32) bridging
  // ClusterSharding EntityRef into ActorRef without creating per-job or per-batch actors.
  private val resourceForwarder: ActorRef[ResourceProtocol.Command] =
    system.systemActorOf(
      Behaviors.receiveMessage[ResourceProtocol.Command] { msg =>
        sharding.entityRefFor(ResourceEntityKey, "domain") ! msg
        Behaviors.same
      },
      routerActorName("res", "domain")
    )

  private val deliveryForwarder: ActorRef[DeliveryProtocol.Command] =
    system.systemActorOf(
      Behaviors.receiveMessage[DeliveryProtocol.Command] { msg =>
        val targetId: Option[String] = msg match {
          case DeliveryProtocol.Deliver(req, _)    => Some(req.deliveryId)
          case DeliveryProtocol.Get(id, _)         => Some(id)
          case DeliveryProtocol.Reconcile(id, _)   => Some(id)
          case _                                   => None
        }
        targetId.foreach(id => sharding.entityRefFor(DeliveryEntityKey, id) ! msg)
        Behaviors.same
      },
      routerActorName("del", "router")
    )

  private val operationForwardersByArea: Map[String, ActorRef[OperationProtocol.Command]] =
    stagesByArea.keys.map { area =>
      val forwarder = system.systemActorOf(
        Behaviors.receiveMessage[OperationProtocol.Command] { msg =>
          val opKeyOpt: Option[String] = msg match {
            case OperationProtocol.Ensure(req, _)     => Some(req.operationKey)
            case OperationProtocol.Get(key, _)        => Some(key)
            case OperationProtocol.Reconcile(key, _)  => Some(key)
            case _                                    => None
          }
          opKeyOpt.foreach { key =>
            val stage = WorkflowStageRuntime.stageFromOperationKey(key)
            sharding.entityRefFor(OperationEntityKey, encodeOperationEntityId(area, stage, key)) ! msg
          }
          Behaviors.same
        },
        routerActorName("op", area)
      )
      area -> forwarder
    }.toMap

  private val managedByArea: Map[String, ManagedOperations] =
    operationForwardersByArea.map { case (area, ref) =>
      area -> new ManagedOperations(_ => ref)
    }

  private val runPort: RunSubmissionPort = new RunSubmissionPort {
    private val prefix = program.definition.id + "/"
    private def resolveRun(submission: RunSubmission): EntityRef[RunProtocol.Request] = {
      require(submission.definitionId.startsWith(prefix), s"unexpected run definitionId: ${submission.definitionId}")
      val area = submission.definitionId.stripPrefix(prefix)
      require(stagesByArea.contains(area), s"unregistered workflow area: $area")
      sharding.entityRefFor(RunEntityKey, encodeRunEntityId(area, submission.runId))
    }
    override def ensure(submission: RunSubmission): Future[RunProtocol.Reply] =
      resolveRun(submission).ask(replyTo =>
        RunProtocol.StartOrAttach(
          submission.runId,
          submission.definitionId,
          submission.definitionVersion,
          submission.codecVersion,
          submission.initialState,
          replyTo
        )
      )
    override def query(submission: RunSubmission): Future[RunProtocol.Reply] =
      resolveRun(submission).ask(replyTo => RunProtocol.GetRun(replyTo))
  }

  private val execution: BatchExecutionPort = new BatchExecutionPort {
    override def prepare(manifest: BatchManifest, grant: ResourceProtocol.Grant): Either[String, RunSubmission] = {
      val d = WorkflowStageRuntime.runDefinition(program, manifest.area)
      Right(RunSubmission(manifest.runId, d.id, d.version, d.codecVersion, BatchCodec.manifestToBytes(manifest)))
    }
    override def classify(manifest: BatchManifest, result: ByteString): Either[String, BatchCompletion] =
      Right(BatchCodec.completionFromBytes(result))
    override def verifyRoute(item: Item, area: String): Either[String, Unit] =
      program.verifyRoute(item, area)
  }

  // Register all 5 durable EventSourcedBehavior entity families on ClusterSharding.
  sharding.init(Entity(ResourceEntityKey) { _ =>
    ResourceCoordinator.behavior(
      pid("resource", "domain"),
      program.capacities,
      program.resourceEvidence,
      resourceSettings
    )
  })

  sharding.init(Entity(OperationEntityKey) { ctx =>
    val (area, stage, operationKey) = decodeOperationEntityId(ctx.entityId)
    require(stagesByArea.get(area).exists(_.contains(stage)), s"unregistered sharded operation area/stage: $area/$stage")
    PersistentOperation.behavior(
      pid("operation", operationKey),
      operationKey,
      program.stageConnector(area, stage),
      operationSettings
    )
  })

  sharding.init(Entity(RunEntityKey) { ctx =>
    val (area, runId) = decodeRunEntityId(ctx.entityId)
    val stages = stagesByArea(area)
    val behavior: Behavior[PersistentMonarch.Command[ByteString]] = PersistentMonarch.managedBehavior(
      pid("run", runId),
      WorkflowStageRuntime.runDefinition(program, area),
      WorkflowStageRuntime.buildInterpreter(area, stages, program),
      codec,
      managedByArea(area)
    )
    behavior.narrow[RunProtocol.Request]
  })

  sharding.init(Entity(DeliveryEntityKey) { ctx =>
    PersistentInbox.behavior(
      pid("delivery", ctx.entityId),
      ctx.entityId,
      runPort,
      deliverySettings
    )
  })

  sharding.init(Entity(JobEntityKey) { ctx =>
    BatchCoordinator.behavior(
      pid("job", ctx.entityId),
      ctx.entityId,
      program.definition,
      resourceForwarder,
      _ => deliveryForwarder,
      execution
    )
  })

  def job(jobId: String): EntityRef[BatchProtocol.Command] =
    sharding.entityRefFor(JobEntityKey, jobId)

  def resourceDomain: EntityRef[ResourceProtocol.Command] =
    sharding.entityRefFor(ResourceEntityKey, "domain")

  /** Explicit, bounded operator reconciliation across sharded Operation -> Inbox -> Job entities. */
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
                getOp = (a, st, key) =>
                  sharding.entityRefFor(OperationEntityKey, encodeOperationEntityId(a, st, key))
                    .ask[OperationProtocol.Reply](OperationProtocol.Get(key, _)),
                reconcileOp = (a, st, key) =>
                  sharding.entityRefFor(OperationEntityKey, encodeOperationEntityId(a, st, key))
                    .ask[OperationProtocol.Reply](OperationProtocol.Reconcile(key, _))
              )
              reconciledOperation.flatMap {
                case Some(reason) => Future.successful(BatchProtocol.Rejected(reason))
                case None => current().flatMap {
                  case BatchProtocol.Current(v) if v.batches.exists(b => b.batchId == batchId && b.phase == "Blocked") =>
                    coordinator.ask[BatchProtocol.Reply](BatchProtocol.Reconcile(batchId, _))
                  case response @ BatchProtocol.Current(v) if !v.batches.exists(_.batchId == batchId) =>
                    Future.successful(response)
                  case response =>
                    val deliveryRef = sharding.entityRefFor(DeliveryEntityKey, batchId + "/delivery")
                    deliveryRef.ask[DeliveryProtocol.Reply](DeliveryProtocol.Get(batchId + "/delivery", _)).flatMap {
                      case DeliveryProtocol.Current(v) if v.phase == DeliveryProtocol.Phase.Blocked =>
                        deliveryRef.ask[DeliveryProtocol.Reply](DeliveryProtocol.Reconcile(batchId + "/delivery", _)).flatMap {
                          case DeliveryProtocol.Rejected(_, reason) => Future.successful(BatchProtocol.Rejected(reason))
                          case _ => current()
                        }
                      case _ => current()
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
}

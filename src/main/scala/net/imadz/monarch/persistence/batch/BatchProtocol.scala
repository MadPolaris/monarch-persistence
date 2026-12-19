package net.imadz.monarch.persistence.batch

import akka.actor.typed.ActorRef
import akka.util.ByteString
import com.typesafe.config.Config
import net.imadz.monarch.persistence.{ProtocolDigest, ProtocolLimits, RunSubmission}
import net.imadz.monarch.persistence.resource.ResourceProtocol
import net.imadz.monarch.persistence.workflow._

/** Capacity is configuration, not a buried constant: batch size (area policy),
  * live items, concurrent batches and accepted history all come from here or
  * from `monarch.batch` config (see batch-reference.conf). There is no fixed
  * 1000-item job ceiling any more; the binding bound is the persisted state
  * envelope. A configuration whose worst-case history cannot fit that envelope
  * is rejected at construction, fail-closed, with a stable error code.
  * Intake beyond the live frontier is absorbed by flow control
  * (BatchProtocol.Backpressured), never silently dropped.
  */
final case class BatchSettings(
    maxAcceptedItems: Int = 1000,
    maxActiveItems: Int = 100,
    maxActiveBytes: Int = 1024 * 1024,
    maxItemBytes: Int = 4096,
    maxResultBytes: Int = 4096,
    maxConcurrentBatches: Int = 4,
    maxTransitions: Int = 16,
    maxBatchCalls: Int = 300,
    maxReconciliations: Int = 3,
    pollIntervalMillis: Long = 250,
    callTimeoutMillis: Long = 5000,
    limits: ProtocolLimits = ProtocolLimits()
) {
  require(maxAcceptedItems > 0 && maxActiveItems > 0 && maxActiveItems <= maxAcceptedItems,
    "BATCH_CAPACITY_ITEMS_INVALID: maxActiveItems must be in 1..maxAcceptedItems")
  require(maxAcceptedItems.toLong * BatchSettings.worstRecordBytes(this) <=
      BatchSettings.HistoryBudgetBytes,
    s"BATCH_CAPACITY_ACCEPTED_EXCEEDS_ENVELOPE: maxAcceptedItems=$maxAcceptedItems with worst-case " +
      s"record ${BatchSettings.worstRecordBytes(this)} bytes exceeds the " +
      s"${BatchSettings.HistoryBudgetBytes}-byte history budget of the state envelope; " +
      "narrow max-item-bytes/max-result-bytes/limits.max-string-bytes or lower max-accepted-items")
  require(maxItemBytes > 0 && maxItemBytes <= 4096 && maxResultBytes > 0 && maxResultBytes <= 4096,
    "BATCH_CAPACITY_ITEM_BYTES_INVALID: item/result must be at most 4096 bytes")
  // Live frontier is two-dimensional: item count and payload bytes bind
  // independently, whichever fills first backpressures intake.
  require(maxActiveBytes > 0 && maxActiveBytes <= limits.maxEnvelopeBytes,
    "BATCH_CAPACITY_ACTIVE_BYTES_INVALID: maxActiveBytes must be in 1..limits.maxEnvelopeBytes")
  require(maxConcurrentBatches > 0 && maxConcurrentBatches <= BatchSettings.MaxConcurrentBatches,
    s"BATCH_CAPACITY_CONCURRENT_BATCHES_INVALID: maxConcurrentBatches must be in " +
      s"1..${BatchSettings.MaxConcurrentBatches}")
  require(maxTransitions > 0 && maxTransitions <= 32 && maxBatchCalls > 0 &&
    maxBatchCalls <= 100000 && maxReconciliations >= 0 && maxReconciliations <= 100,
    "BATCH_CAPACITY_BUDGET_INVALID: invalid bounded job settings")
  require(pollIntervalMillis > 0 && pollIntervalMillis <= 86400000L && callTimeoutMillis > 0 &&
    callTimeoutMillis <= 86400000L, "BATCH_CAPACITY_TIMER_INVALID: invalid coordinator timer settings")
}

object BatchSettings {
  val ConfigPath: String = "monarch.batch"

  /** Persisted state envelope minus the live frontier reserved inside it.
    * History records are retained for the job identity, so accepted capacity
    * is derived from this budget instead of a fixed item count.
    */
  val HistoryBudgetBytes: Long =
    BatchCodec.MaxEnvelopeBytes.toLong - BatchCodec.MaxActiveBytes.toLong

  /** Sanity ceiling for concurrent batches; the live-frontier byte budget in
    * the codec is the binding bound, this only rejects absurd configurations.
    */
  val MaxConcurrentBatches: Int = BatchCodec.MaxBatches

  /** Worst-case persisted bytes of one history record under these settings,
    * capped by the codec's per-record ceiling. Strings are itemId, area,
    * compatibilityKey, batchId and reason, plus one lineage entry per
    * transition; 1024 bytes cover digest, counters, executions and framing.
    */
  def worstRecordBytes(settings: BatchSettings): Long = math.min(
    BatchCodec.MaxRecordBytes.toLong,
    settings.maxItemBytes.toLong + settings.maxResultBytes +
      (5L + settings.maxTransitions) * settings.limits.maxStringBytes + 1024L)

  /** Largest maxAcceptedItems this item/result/string shape can carry. */
  def maxAcceptedCapacity(settings: BatchSettings): Long =
    HistoryBudgetBytes / worstRecordBytes(settings)

  def fromConfig(config: Config): BatchSettings = {
    val c = config.getConfig(ConfigPath)
    val l = c.getConfig("limits")
    BatchSettings(
      maxAcceptedItems = c.getInt("max-accepted-items"),
      maxActiveItems = c.getInt("max-active-items"),
      maxActiveBytes = c.getInt("max-active-bytes"),
      maxItemBytes = c.getInt("max-item-bytes"),
      maxResultBytes = c.getInt("max-result-bytes"),
      maxConcurrentBatches = c.getInt("max-concurrent-batches"),
      maxTransitions = c.getInt("max-transitions"),
      maxBatchCalls = c.getInt("max-batch-calls"),
      maxReconciliations = c.getInt("max-reconciliations"),
      pollIntervalMillis = c.getDuration("poll-interval").toMillis,
      callTimeoutMillis = c.getDuration("call-timeout").toMillis,
      limits = ProtocolLimits(
        maxRequestBytes = l.getInt("max-request-bytes"), maxStateBytes = l.getInt("max-state-bytes"),
        maxResultBytes = l.getInt("max-result-bytes"), maxEvidenceBytes = l.getInt("max-evidence-bytes"),
        maxEnvelopeBytes = l.getInt("max-envelope-bytes"), maxStringBytes = l.getInt("max-string-bytes"),
        maxPlanSteps = l.getInt("max-plan-steps"), maxMetadataEntries = l.getInt("max-metadata-entries")))
  }
}

/** Per-area fixed capacity override from `monarch.batch.areas.<area-id>`:
  * batch size and concurrent batches (parallelism) for one area. Either may
  * be omitted in config, keeping the definition's declared value.
  */
final case class AreaCapacity(batchSize: Option[Int] = None, parallelism: Option[Int] = None) {
  require(batchSize.forall(_ > 0),
    "BATCH_CAPACITY_AREA_SIZE_INVALID: area batch-size must be positive")
  require(parallelism.forall(_ > 0),
    "BATCH_CAPACITY_AREA_PARALLELISM_INVALID: area parallelism must be positive")
}

final case class BatchDefinition(id: String, version: String, areas: Vector[AreaDefinition],
    settings: BatchSettings = BatchSettings()) {
  require(id.nonEmpty && version.nonEmpty && areas.nonEmpty && areas.size <= 32 &&
    areas.map(_.id).distinct.size == areas.size, "workflow must have unique bounded areas")
  // In-flight memory bound: only unsettled work is resident, and each
  // in-flight item is held twice (coordinator record + area manifest copy),
  // so resident items are bounded by copyFactor * sum(parallelism * batch
  // size) over areas. That sum must fit the live frontier; a configuration
  // whose areas can never concurrently fill within the frontier is rejected
  // at construction instead of silently never reaching its declared shape.
  require(areas.map(a => a.parallelism.toLong * a.batch.maxItems).sum <= settings.maxActiveItems,
    "BATCH_CAPACITY_IN_FLIGHT_EXCEEDS_FRONTIER: sum over areas of parallelism*batch-size=" +
      areas.map(a => a.parallelism.toLong * a.batch.maxItems).sum +
      s" (resident copies x${BatchDefinition.InFlightCopyFactor}) exceeds maxActiveItems=" +
      s"${settings.maxActiveItems}; lower area parallelism/batch-size or raise max-active-items")
  require(areas.forall(a => a.batch.maxItems <= settings.maxActiveItems &&
    a.batch.maxItems.toLong * settings.maxItemBytes <= settings.maxActiveBytes),
    "BATCH_CAPACITY_AREA_EXCEEDS_FRONTIER: capacity must accommodate every area's legal batch")
  require(areas.forall(a => a.batch.maxItems.toLong * settings.maxItemBytes <= BatchCodec.MaxValueBytes),
    "BATCH_CAPACITY_BATCH_EXCEEDS_MANIFEST: an area batch payload must fit the manifest byte budget; " +
      "raise batch size only with narrower max-item-bytes")
  val byId: Map[String, AreaDefinition] = areas.map(a => a.id -> a).toMap
  def fingerprint: String = BatchCodec.definitionDigest(this)

  /** Resident in-flight item copies bound for this definition. */
  def inFlightItemBound: Long =
    BatchDefinition.InFlightCopyFactor *
      areas.map(a => a.parallelism.toLong * a.batch.maxItems).sum
}

object BatchDefinition {
  /** Coordinator record + area manifest copy of each in-flight item. */
  val InFlightCopyFactor: Long = 2L

  /** Per-area capacities declared under `monarch.batch.areas`. Unknown keys
    * inside an area block fail closed instead of being silently ignored.
    */
  def areaCapacities(config: Config): Map[String, AreaCapacity] = {
    val batch = config.getConfig(BatchSettings.ConfigPath)
    if (!batch.hasPath("areas")) Map.empty
    else {
      import scala.jdk.CollectionConverters._
      val areas = batch.getConfig("areas")
      areas.root().keySet().asScala.toVector.sorted.map { areaId =>
        val c = areas.getConfig(areaId)
        val unknown = c.root().keySet().asScala.toSet -- Set("batch-size", "parallelism")
        require(unknown.isEmpty,
          s"BATCH_CAPACITY_AREA_CONFIG_UNKNOWN: area '$areaId' has unknown keys " +
            unknown.toVector.sorted.mkString("[", ",", "]") +
            "; only batch-size and parallelism are declared")
        areaId -> AreaCapacity(
          batchSize = if (c.hasPath("batch-size")) Some(c.getInt("batch-size")) else None,
          parallelism = if (c.hasPath("parallelism")) Some(c.getInt("parallelism")) else None)
      }.toMap
    }
  }

  /** Definition with settings and per-area capacities read from config.
    * Overrides land in the AreaDefinitions themselves, so the definition
    * digest pins the effective shape. An override naming an undeclared area
    * fails closed (a typo must not silently fall back to defaults); areas
    * without an override keep their declared capacity.
    */
  def fromConfig(id: String, version: String, areas: Vector[AreaDefinition],
      config: Config): BatchDefinition = {
    val capacities = areaCapacities(config)
    val undeclared = capacities.keySet -- areas.map(_.id).toSet
    require(undeclared.isEmpty,
      "BATCH_CAPACITY_AREA_UNDECLARED: monarch.batch.areas names undeclared areas " +
        undeclared.toVector.sorted.mkString("[", ",", "]") +
        "; declared areas are " + areas.map(_.id).mkString("[", ",", "]"))
    val effective = areas.map { area =>
      capacities.get(area.id) match {
        case None => area
        case Some(capacity) =>
          val batch = area.batch match {
            case p: BatchPolicy.CountOrWait => capacity.batchSize match {
              case Some(size) => p.copy(maxItems = size, minItems = math.min(p.minItems, size))
              case None => p
            }
          }
          area.copy(batch = batch, parallelism = capacity.parallelism.getOrElse(area.parallelism))
      }
    }
    BatchDefinition(id, version, effective, BatchSettings.fromConfig(config))
  }
}

/** Host-only pure mapping: no effects in prepare/classify. Side effects execute in the child Monarch run. */
trait BatchExecutionPort {
  def prepare(manifest: BatchManifest, grant: ResourceProtocol.Grant): Either[String, RunSubmission]
  def classify(manifest: BatchManifest, result: ByteString): Either[String, BatchCompletion]
  /** Explicit allowlist/contract for a query-only verification step; never a blind business retry. */
  def verifyRoute(item: Item, area: String): Either[String, Unit] = Left("no verification route registered")
}

object BatchProtocol {
  sealed trait Command
  sealed trait Wire
  sealed trait Reply extends Wire
  final case class Offer(sequence: Long, itemId: String, payload: ByteString, area: String,
      compatibilityKey: String, replyTo: ActorRef[Reply]) extends Command with Wire {
    def fingerprint: String = ProtocolDigest.fields(Vector(ByteString(sequence.toString), ByteString(itemId), payload,
      ByteString(area), ByteString(compatibilityKey)))
  }
  final case class CloseInput(replyTo: ActorRef[Reply]) extends Command with Wire
  final case class Get(replyTo: ActorRef[Reply], afterSequence: Long = -1L, limit: Int = 100) extends Command with Wire
  final case class Reconcile(batchId: String, replyTo: ActorRef[Reply]) extends Command with Wire
  /** Only a held item may enter a registered verification area. This is not force-success or blind retry. */
  final case class VerifyItem(sequence: Long, verificationArea: String, compatibilityKey: String,
      replyTo: ActorRef[Reply]) extends Command with Wire
  final case class Accepted(sequence: Long, itemId: String, duplicate: Boolean) extends Reply
  final case class Backpressured(reason: String) extends Reply
  final case class Rejected(reason: String) extends Reply
  final case class Current(view: View) extends Reply
  final case class ItemView(sequence: Long, itemId: String, area: String, phase: String, executions: Map[String, Int],
      reason: Option[String], result: ByteString)
  final case class BatchView(batchId: String, area: String, phase: String, itemIds: Vector[String],
      reservationId: Option[String], deliveryId: Option[String], reason: Option[String])
  final case class View(jobId: String, phase: String, inputClosed: Boolean, accepted: Long,
      succeeded: Int, failed: Int, held: Int, active: Int, activeBytes: Long,
      batches: Vector[BatchView], items: Vector[ItemView], truncated: Boolean, reason: Option[String])

  private[persistence] final case class Drive(generation: Long, token: Long) extends Command
  private[persistence] sealed trait CallResult
  private[persistence] final case class ResourceResult(reply: ResourceProtocol.Reply) extends CallResult
  private[persistence] final case class DeliveryResult(reply: net.imadz.monarch.persistence.delivery.DeliveryProtocol.Reply) extends CallResult
  private[persistence] final case class Called(generation: Long, batchId: String, callId: Long,
      result: scala.util.Try[CallResult]) extends Command
  private[persistence] final case class CallTimeout(generation: Long, batchId: String, callId: Long) extends Command
}

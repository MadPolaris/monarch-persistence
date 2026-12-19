package net.imadz.monarch.persistence

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.persistence.typed.PersistenceId
import akka.util.ByteString
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.persistence.batch._
import net.imadz.monarch.persistence.delivery.DeliveryProtocol
import net.imadz.monarch.persistence.resource.ResourceProtocol
import net.imadz.monarch.persistence.workflow._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.util.UUID

/** Step 1 of monarch-persistence issue #2: capacity is configuration.
  * Batch size, live items and concurrent batches come from monarch.batch;
  * the old fixed 1000-record job ceiling is replaced by a history budget
  * derived from the state envelope, fail-closed with BATCH_CAPACITY_* codes.
  */
class BatchCapacityConfigSpec extends ScalaTestWithActorTestKit(
  SerializedValidationJournal.config.withFallback(ConfigFactory.load()))
    with AnyWordSpecLike with Matchers {
  private implicit val ec: scala.concurrent.ExecutionContext = system.executionContext

  private def config(overrides: String) =
    ConfigFactory.parseString(overrides).withFallback(ConfigFactory.load())

  "monarch.batch configuration" should {
    "pin reference.conf defaults exactly to BatchSettings()" in {
      BatchSettings.fromConfig(ConfigFactory.load()) shouldBe BatchSettings()
    }

    "read batch capacity overrides as exact values" in {
      val settings = BatchSettings.fromConfig(config(
        """monarch.batch {
          |  max-accepted-items = 2000
          |  max-active-items = 2000
          |  max-active-bytes = 1048576
          |  max-item-bytes = 256
          |  max-result-bytes = 256
          |  max-concurrent-batches = 5
          |  limits.max-string-bytes = 128
          |}""".stripMargin))
      settings shouldBe BatchSettings(maxAcceptedItems = 2000, maxActiveItems = 2000,
        maxActiveBytes = 1048576, maxItemBytes = 256, maxResultBytes = 256,
        maxConcurrentBatches = 5, limits = ProtocolLimits(maxStringBytes = 128))
    }

    "reject over-envelope accepted capacity fail-closed with an error code" in {
      // Default shape: worst record is the 24 KiB codec cap, history budget
      // is 28 MiB, so 2000 records cannot fit and must not construct.
      BatchSettings.maxAcceptedCapacity(BatchSettings()) shouldBe 1194L
      val rejected = intercept[IllegalArgumentException](
        BatchSettings.fromConfig(config("monarch.batch.max-accepted-items = 2000")))
      rejected.getMessage should include("BATCH_CAPACITY_ACCEPTED_EXCEEDS_ENVELOPE")
      val frontier = intercept[IllegalArgumentException](
        BatchSettings.fromConfig(config("monarch.batch.max-active-bytes = 4194305")))
      frontier.getMessage should include("BATCH_CAPACITY_ACTIVE_BYTES_INVALID")
      val concurrent = intercept[IllegalArgumentException](
        BatchSettings.fromConfig(config("monarch.batch.max-concurrent-batches = 257")))
      concurrent.getMessage should include("BATCH_CAPACITY_CONCURRENT_BATCHES_INVALID")
      val area = intercept[IllegalArgumentException](BatchDefinition("job", "1",
        Vector(AreaDefinition("a", "1", BatchPolicy.countOrWait(2000, 0), Map("r" -> 1))),
        BatchSettings(maxAcceptedItems = 2000, maxActiveItems = 2000, maxActiveBytes = 4194304,
          maxItemBytes = 1024, maxResultBytes = 256, limits = ProtocolLimits(maxStringBytes = 128))))
      area.getMessage should include("BATCH_CAPACITY_BATCH_EXCEEDS_MANIFEST")
    }

    "carry a 2000-item batch and 2000-record history when the shape fits" in {
      val settings = BatchSettings(maxAcceptedItems = 2000, maxActiveItems = 2000,
        maxItemBytes = 256, maxResultBytes = 256, maxConcurrentBatches = 5,
        limits = ProtocolLimits(maxStringBytes = 128))
      val definition = BatchDefinition("job", "1",
        Vector(AreaDefinition("a", "1", BatchPolicy.countOrWait(2000, 0), Map("r" -> 1))), settings)
      definition.fingerprint should have length 64
      val items = Vector.tabulate(2000)(n =>
        Item(n.toLong, s"item-$n", Vector.fill[Byte](32)(1), "key", "a"))
      val manifest = BatchManifest("job", "job/batch-0", "a", "1", items, 1L)
      BatchCodec.manifestFromBytes(BatchCodec.manifestToBytes(manifest)) shouldBe manifest
      val history = items.map(i => i.sequence ->
        ItemRecord(i, "a" * 64, "Succeeded", 1L, 1L, result = Vector.fill[Byte](32)(2))).toMap
      val state = BatchState(Some("job"), Some(definition.fingerprint), nextSequence = 2000,
        nextBatch = 1, closed = true, records = history)
      BatchCodec.stateFromProto(BatchCodec.stateToProto(state)) shouldBe state
    }

    "apply configured accepted capacity in a running coordinator" in {
      val settings = BatchSettings.fromConfig(config(
        """monarch.batch {
          |  max-accepted-items = 2
          |  max-active-items = 2
          |  max-concurrent-batches = 1
          |}""".stripMargin))
      val definition = BatchDefinition("capacity-job", "1",
        Vector(AreaDefinition("a", "1", BatchPolicy.CountOrWait(2, 60000, minItems = 2),
          Map("r" -> 1))), settings)
      val resources = createTestProbe[ResourceProtocol.Command]()
      val deliveries = createTestProbe[DeliveryProtocol.Command]()
      val execution = new BatchExecutionPort {
        override def prepare(m: BatchManifest, grant: ResourceProtocol.Grant): Either[String, RunSubmission] =
          Right(RunSubmission(m.runId, m.area, "1", "1", BatchCodec.manifestToBytes(m)))
        override def classify(m: BatchManifest, result: ByteString): Either[String, BatchCompletion] =
          Right(BatchCodec.completionFromBytes(result))
      }
      val id = PersistenceId.ofUniqueId("batch-capacity-" + UUID.randomUUID())
      val ref = spawn(BatchCoordinator.behavior(id, id.id, definition,
        resources.ref, _ => deliveries.ref, execution))
      val replies = createTestProbe[BatchProtocol.Reply]()
      ref ! BatchProtocol.Offer(0L, "item-0", ByteString("x"), "a", "key", replies.ref)
      replies.expectMessage(BatchProtocol.Accepted(0L, "item-0", duplicate = false))
      ref ! BatchProtocol.Offer(1L, "item-1", ByteString("x"), "a", "key", replies.ref)
      replies.expectMessage(BatchProtocol.Accepted(1L, "item-1", duplicate = false))
      ref ! BatchProtocol.Offer(2L, "item-2", ByteString("x"), "a", "key", replies.ref)
      replies.expectMessage(BatchProtocol.Rejected(
        "BATCH_JOB_CAPACITY_REACHED: configured maxAcceptedItems reached; " +
          "close this job and start a new identity"))
    }
  }
}

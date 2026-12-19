package net.imadz.monarch.persistence

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorRef
import akka.actor.typed.scaladsl.Behaviors
import akka.persistence.typed.PersistenceId
import akka.util.ByteString
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.persistence.batch._
import net.imadz.monarch.persistence.delivery.DeliveryProtocol
import net.imadz.monarch.persistence.resource.{ResourceCoordinator, ResourceEvidenceValidator, ResourceProtocol}
import net.imadz.monarch.persistence.workflow._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** Issue #4 (requirement one): fixed per-area capacity from configuration,
  * and exact re-division inside the job when collected upstream results move
  * to the next area (purchase 1000/file -> P2P 2000/batch). Results are
  * collected by the job coordinator; a partial exact-division batch seals
  * only after upstream collection completes, so the division is exact.
  */
class AreaCapacityRebatchSpec extends ScalaTestWithActorTestKit(
  SerializedValidationJournal.config.withFallback(ConfigFactory.load()))
    with AnyWordSpecLike with Matchers {
  private implicit val ec: scala.concurrent.ExecutionContext = system.executionContext
  private val proof = ByteString("verified-result")
  private val evidence = new ResourceEvidenceValidator {
    override def validate(grant: ResourceProtocol.Grant, supplied: ResourceProtocol.Proof): Either[String, Unit] =
      if (supplied.evidence == proof) Right(()) else Left("unknown cannot release resources")
  }
  // Declared shapes are placeholders; monarch.batch.areas overrides them.
  private val declaredAreas = Vector(
    AreaDefinition("purchase", "1",
      BatchPolicy.CountOrWait(1, 3600000L, minItems = 1), Map("purchase-res" -> 1), maxExecutions = 1),
    AreaDefinition("p2p", "1",
      BatchPolicy.CountOrWait(1, 3600000L, minItems = 1, exactDivision = true),
      Map("p2p-res" -> 1), maxExecutions = 1))

  private def config(purchaseSize: Int, extra: String = "") = ConfigFactory.parseString(
    s"""monarch.batch {
       |  max-accepted-items = 5500
       |  max-active-items = 5500
       |  max-active-bytes = 1048576
       |  max-item-bytes = 64
       |  max-result-bytes = 64
       |  max-concurrent-batches = 4
       |  limits.max-string-bytes = 128
       |  areas {
       |    purchase { batch-size = $purchaseSize, parallelism = 1 }
       |    p2p { batch-size = 2000, parallelism = 1 }
       |  }
       |  $extra
       |}""".stripMargin).withFallback(ConfigFactory.load())

  private def view(ref: ActorRef[BatchProtocol.Command]): BatchProtocol.View = {
    val p = createTestProbe[BatchProtocol.Reply]()
    ref ! BatchProtocol.Get(p.ref)
    p.receiveMessage().asInstanceOf[BatchProtocol.Current].view
  }

  /** Runs 5500 items purchase -> p2p through a real coordinator and returns
    * every sealed manifest in seal order.
    */
  private def runRebatch(purchaseSize: Int): Vector[BatchManifest] = {
    val definition = BatchDefinition.fromConfig("rebatch-job", "1", declaredAreas, config(purchaseSize))
    val manifests = new ConcurrentLinkedQueue[BatchManifest]()
    val inbox = spawn(Behaviors.receiveMessage[DeliveryProtocol.Command] {
      case DeliveryProtocol.Deliver(request, replyTo) =>
        val m = BatchCodec.manifestFromBytes(request.child.initialState)
        manifests.add(m)
        val decisions = m.items.map { item =>
          val next = if (m.area == "purchase") ItemDisposition.Route("p2p", "fund")
            else ItemDisposition.Completed(Vector[Byte](1))
          ItemDecision(item.itemId, next)
        }
        replyTo ! DeliveryProtocol.Current(DeliveryProtocol.View(request.deliveryId,
          Some(request.fingerprint), Some(request.child.runId), "Completed",
          Some(BatchCodec.completionToBytes(
            BatchCompletion(decisions, ResourceDisposition.Release(proof.toVector)))), None))
        Behaviors.same
      case _ => Behaviors.same
    })
    val id = "rebatch-" + UUID.randomUUID()
    val resources = spawn(ResourceCoordinator.behavior(PersistenceId.ofUniqueId(id + "-resources"),
      Map("purchase-res" -> 1, "p2p-res" -> 1), evidence))
    val execution = new BatchExecutionPort {
      override def prepare(m: BatchManifest, grant: ResourceProtocol.Grant): Either[String, RunSubmission] =
        Right(RunSubmission(m.runId, m.area, "1", "1", BatchCodec.manifestToBytes(m)))
      override def classify(m: BatchManifest, result: ByteString): Either[String, BatchCompletion] =
        Right(BatchCodec.completionFromBytes(result))
    }
    val ref = spawn(BatchCoordinator.behavior(PersistenceId.ofUniqueId(id), id, definition,
      resources, _ => inbox, execution))
    try {
      val replies = createTestProbe[BatchProtocol.Reply]()
      (0 until 5500).foreach { n =>
        ref ! BatchProtocol.Offer(n.toLong, s"item-$n", ByteString("x"), "purchase", "fund", replies.ref)
        replies.expectMessage(BatchProtocol.Accepted(n.toLong, s"item-$n", duplicate = false))
      }
      ref ! BatchProtocol.CloseInput(replies.ref)
      replies.receiveMessage() shouldBe a[BatchProtocol.Current]
      createTestProbe[Unit]().awaitAssert({
        val current = view(ref)
        current.phase shouldBe "Drained"
        current.succeeded shouldBe 5500
        current.failed shouldBe 0
        current.active shouldBe 0
      }, 120.seconds, 500.millis)
      manifests.asScala.toVector
    } finally {
      testKit.stop(ref); testKit.stop(resources); testKit.stop(inbox)
    }
  }

  "per-area capacity configuration" should {
    "override batch size and parallelism exactly and pin them in the digest" in {
      val definition = BatchDefinition.fromConfig("rebatch-job", "1", declaredAreas, config(1000))
      definition.byId("purchase").batch.maxItems shouldBe 1000
      definition.byId("purchase").parallelism shouldBe 1
      definition.byId("p2p").batch.maxItems shouldBe 2000
      definition.byId("p2p").parallelism shouldBe 1
      // In-flight bound: 2 copies * (1*1000 + 1*2000).
      definition.inFlightItemBound shouldBe 6000L
      val resized = BatchDefinition.fromConfig("rebatch-job", "1", declaredAreas, config(500))
      resized.byId("purchase").batch.maxItems shouldBe 500
      resized.inFlightItemBound shouldBe 5000L
      resized.fingerprint should not be definition.fingerprint
      // No areas block: declared capacities stand.
      val plain = BatchDefinition.fromConfig("rebatch-job", "1", declaredAreas,
        ConfigFactory.parseString("monarch.batch.areas {}").withFallback(ConfigFactory.load()))
      plain.areas shouldBe declaredAreas
    }

    "fail closed with codes for undeclared areas, unknown keys and bad values" in {
      val undeclared = intercept[IllegalArgumentException](
        BatchDefinition.fromConfig("rebatch-job", "1", declaredAreas,
          config(1000, "areas { purchse { batch-size = 1000 } }")))
      undeclared.getMessage should include("BATCH_CAPACITY_AREA_UNDECLARED")
      undeclared.getMessage should include("purchse")
      val unknownKey = intercept[IllegalArgumentException](
        BatchDefinition.fromConfig("rebatch-job", "1", declaredAreas,
          ConfigFactory.parseString(
            "monarch.batch.areas { purchase { batchsize = 1000 } }")
            .withFallback(config(1000))))
      unknownKey.getMessage should include("BATCH_CAPACITY_AREA_CONFIG_UNKNOWN")
      val zero = intercept[IllegalArgumentException](
        BatchDefinition.fromConfig("rebatch-job", "1", declaredAreas, config(0)))
      zero.getMessage should include("BATCH_CAPACITY_AREA_SIZE_INVALID")
      val negative = intercept[IllegalArgumentException](
        BatchDefinition.fromConfig("rebatch-job", "1", declaredAreas,
          ConfigFactory.parseString(
            "monarch.batch.areas { p2p { parallelism = -1 } }").withFallback(config(1000))))
      negative.getMessage should include("BATCH_CAPACITY_AREA_PARALLELISM_INVALID")
    }

    "reject an in-flight shape that cannot fit the live frontier" in {
      // 10 concurrent batches of 1000 in each of 9 areas = 90000 in flight
      // (180000 resident copies) cannot fit a 5500-item frontier.
      val areas = (1 to 9).toVector.map(n => AreaDefinition(s"area-$n", "1",
        BatchPolicy.countOrWait(1000, 0), Map("r" -> 1), parallelism = 10))
      val settings = BatchSettings(maxAcceptedItems = 5500, maxActiveItems = 5500,
        maxItemBytes = 64, maxResultBytes = 64, limits = ProtocolLimits(maxStringBytes = 128))
      val rejected = intercept[IllegalArgumentException](
        BatchDefinition("wide", "1", areas, settings))
      rejected.getMessage should include("BATCH_CAPACITY_IN_FLIGHT_EXCEEDS_FRONTIER")
      rejected.getMessage should include("90000")
    }

    "reject duplicate or missing items in a completion exactly" in {
      val items = Vector.tabulate(3)(n => Item(n.toLong, s"item-$n", Vector[Byte](1), "fund", "purchase"))
      val manifest = BatchManifest("job", "job/batch-0", "purchase", "1", items, 1L)
      val duplicate = BatchCompletion(Vector(
        ItemDecision("item-0", ItemDisposition.Route("p2p", "fund")),
        ItemDecision("item-0", ItemDisposition.Route("p2p", "fund")),
        ItemDecision("item-2", ItemDisposition.Route("p2p", "fund"))),
        ResourceDisposition.Release(proof.toVector))
      BatchConservation.validate(manifest, duplicate,
        declaredAreas.map(a => a.id -> a).toMap, 16) shouldBe
        Some("result must cover every manifest item exactly once, without foreign ids")
    }
  }

  "exact re-division inside the job" should {
    "divide 5500 items as [1000x5,500] then re-divide as [2000,2000,1500]" in {
      val manifests = runRebatch(1000)
      val purchase = manifests.filter(_.area == "purchase")
      val p2p = manifests.filter(_.area == "p2p")
      purchase.map(_.items.size) shouldBe Vector(1000, 1000, 1000, 1000, 1000, 500)
      purchase.flatMap(_.items.map(_.sequence)) shouldBe (0L until 5500L).toVector
      p2p.map(_.items.size) shouldBe Vector(2000, 2000, 1500)
      p2p.flatMap(_.items.map(_.sequence)) shouldBe (0L until 5500L).toVector
      p2p.flatMap(_.items.map(_.itemId)) shouldBe (0 until 5500).map(n => s"item-$n").toVector
    }

    "follow a changed area configuration: purchase 500 divides as [500x11]" in {
      val manifests = runRebatch(500)
      val purchase = manifests.filter(_.area == "purchase")
      val p2p = manifests.filter(_.area == "p2p")
      purchase.map(_.items.size) shouldBe Vector.fill(11)(500)
      purchase.flatMap(_.items.map(_.sequence)) shouldBe (0L until 5500L).toVector
      p2p.map(_.items.size) shouldBe Vector(2000, 2000, 1500)
      p2p.flatMap(_.items.map(_.sequence)) shouldBe (0L until 5500L).toVector
    }
  }
}

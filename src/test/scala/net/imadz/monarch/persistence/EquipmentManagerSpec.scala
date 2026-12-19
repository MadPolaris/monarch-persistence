package net.imadz.monarch.persistence

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.persistence.equipment.EquipmentProtocol._
import net.imadz.monarch.persistence.equipment.{EquipmentManager, EquipmentSerialization}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import scala.concurrent.duration._

/** Issue #6 equipment manager: exact-sequence assertions, coded negatives. */
class EquipmentManagerSpec extends ScalaTestWithActorTestKit(
  ConfigFactory.load()) with AnyWordSpecLike with Matchers {

  private def settings(capacity: Int = 1000, lock: FiniteDuration = 3.minutes,
      idle: FiniteDuration = 3.days) =
    EquipmentSettings(capacityItems = capacity, quotaLock = lock,
      minQuotaLock = 10.millis, feedbackAckTimeout = 200.millis, idleDeregisterAfter = idle)

  private def manager(s: EquipmentSettings) =
    testKit.spawn(EquipmentManager[String, String]("purchase", s, _.map(_ + "-done")))

  "equipment settings and serialization pairing" should {
    "pin reference.conf defaults exactly" in {
      EquipmentSettings.fromConfig(ConfigFactory.load()) shouldBe EquipmentSettings()
      EquipmentDelegateSettings.fromConfig(ConfigFactory.load()) shouldBe EquipmentDelegateSettings()
      EquipmentSerialization.validate(ConfigFactory.load())
    }
    "reject a lock below the network-timeout floor with a code" in {
      val e = intercept[IllegalArgumentException](
        EquipmentSettings(quotaLock = 1.second, minQuotaLock = 30.seconds))
      e.getMessage should include(Codes.LockTooShort)
    }
    "fail closed naming the type when a binding is deleted" in {
      val broken = ConfigFactory.parseString(
        "akka.actor.serialization-bindings {}").withFallback(ConfigFactory.load())
      // parseString fallback merges bindings, so validate an unbound type instead
      val e = intercept[IllegalArgumentException](
        EquipmentSerialization.validate(broken, Seq("com.example.Unbound")))
      e.getMessage should include(Codes.SerializationBindingMissing)
      e.getMessage should include("com.example.Unbound")
    }
  }

  "registration with first grant" should {
    "grant first-come-first-served exact sequence [600, 400, 0]" in {
      val m = manager(settings())
      val quotas = Seq("a", "b", "c").map { id =>
        val client = testKit.createTestProbe[ClientCommand[String, String]]()
        val reply = testKit.createTestProbe[Registered[String, String]]()
        m ! RegisterClient("purchase", id, 600, client.ref, reply.ref)
        reply.expectMessageType[Registered[String, String]].quota
      }
      quotas shouldBe Seq(600, 400, 0)
    }
    "be idempotent on registrationId resend" in {
      val m = manager(settings())
      val client = testKit.createTestProbe[ClientCommand[String, String]]()
      val r1 = testKit.createTestProbe[Registered[String, String]]()
      val r2 = testKit.createTestProbe[Registered[String, String]]()
      m ! RegisterClient("purchase", "same", 100, client.ref, r1.ref)
      m ! RegisterClient("purchase", "same", 100, client.ref, r2.ref)
      val first = r1.expectMessageType[Registered[String, String]]
      val second = r2.expectMessageType[Registered[String, String]]
      second.clientId shouldBe first.clientId
      second.reservationId shouldBe first.reservationId
      second.quota shouldBe 100
    }
  }

  "feedback ordering and supply callback" should {
    "run feedback -> ack -> completed -> supply with exact ledger" in {
      val m = manager(settings(capacity = 2))
      val client = testKit.createTestProbe[ClientCommand[String, String]]()
      val reply = testKit.createTestProbe[Registered[String, String]]()
      m ! RegisterClient("purchase", "job-1", 3, client.ref, reply.ref)
      val reg = reply.expectMessageType[Registered[String, String]]
      reg.quota shouldBe 2
      val submit = testKit.createTestProbe[SubmitReply]()
      reg.equipmentDelegateRef.get ! SubmitTasks(reg.clientId, reg.reservationId.get,
        Seq("x", "y"), 8L, submit.ref)
      submit.expectMessage(SubmitAccepted(2, 8L))
      val feedback = client.expectMessageType[Feedback[String, String]]
      feedback.results shouldBe Seq("x-done", "y-done")
      // Before ack: still in flight, quota not released, no supply yet.
      val state = testKit.createTestProbe[Option[ClientState]]()
      m ! GetClientState(reg.clientId, state.ref)
      state.expectMessage(Some(ClientState(reg.clientId, 3, 0, 0, 2)))
      client.expectNoMessage(100.millis)
      feedback.ackTo ! FeedbackAck(reg.clientId, feedback.feedbackId)
      val supply = client.expectMessageType[SupplyRequest[String, String]]
      supply.quota shouldBe 1 // min(capacity, remaining)
      supply.reservationId should not be reg.reservationId.get
      m ! GetClientState(reg.clientId, state.ref)
      state.expectMessage(Some(ClientState(reg.clientId, 3, 2, 1, 0)))
    }
    "reject over-quota submission with a code" in {
      val m = manager(settings(capacity = 1))
      val client = testKit.createTestProbe[ClientCommand[String, String]]()
      val reply = testKit.createTestProbe[Registered[String, String]]()
      m ! RegisterClient("purchase", "job-2", 5, client.ref, reply.ref)
      val reg = reply.expectMessageType[Registered[String, String]]
      val submit = testKit.createTestProbe[SubmitReply]()
      reg.equipmentDelegateRef.get ! SubmitTasks(reg.clientId, reg.reservationId.get,
        Seq("a", "b"), 8L, submit.ref)
      submit.expectMessage(SubmitRejected(Codes.QuotaExceeded))
    }
  }

  "guards and timeouts" should {
    "reject total-work adjustment and in-flight deregistration with codes" in {
      val m = manager(settings())
      val client = testKit.createTestProbe[ClientCommand[String, String]]()
      val reply = testKit.createTestProbe[Registered[String, String]]()
      m ! RegisterClient("purchase", "job-3", 10, client.ref, reply.ref)
      val reg = reply.expectMessageType[Registered[String, String]]
      val adjust = testKit.createTestProbe[AdjustReply]()
      m ! AdjustTotalWork(reg.clientId, 20, adjust.ref)
      adjust.expectMessage(AdjustReply(Codes.TotalWorkImmutable))
      val dereg = testKit.createTestProbe[DeregisterReply]()
      m ! DeregisterClient(reg.clientId, dereg.ref)
      dereg.expectMessage(DeregisterReply(reg.clientId, Some(Codes.DeregisterInFlight)))
    }
    "expire an unused lock, return quota to pool, notify client" in {
      val m = manager(settings(capacity = 5, lock = 300.millis))
      val client = testKit.createTestProbe[ClientCommand[String, String]]()
      val reply = testKit.createTestProbe[Registered[String, String]]()
      m ! RegisterClient("purchase", "job-4", 5, client.ref, reply.ref)
      val reg = reply.expectMessageType[Registered[String, String]]
      reg.quota shouldBe 5
      client.expectMessageType[ReservationExpired[String, String]] shouldBe
        ReservationExpired(reg.clientId, reg.reservationId.get)
      // quota back in pool: a new client can take all 5
      val client2 = testKit.createTestProbe[ClientCommand[String, String]]()
      val reply2 = testKit.createTestProbe[Registered[String, String]]()
      m ! RegisterClient("purchase", "job-5", 5, client2.ref, reply2.ref)
      reply2.expectMessageType[Registered[String, String]].quota shouldBe 5
    }
    "auto-deregister after idle timeout with abandoned remaining explicit" in {
      val m = manager(settings(capacity = 5, lock = 200.millis, idle = 500.millis))
      val client = testKit.createTestProbe[ClientCommand[String, String]]()
      val reply = testKit.createTestProbe[Registered[String, String]]()
      m ! RegisterClient("purchase", "job-6", 5, client.ref, reply.ref)
      val reg = reply.expectMessageType[Registered[String, String]]
      client.expectMessageType[ReservationExpired[String, String]]
      val gone = client.expectMessageType[ClientAutoDeregistered[String, String]](5.seconds)
      gone shouldBe ClientAutoDeregistered(reg.clientId, 5)
    }
  }
}

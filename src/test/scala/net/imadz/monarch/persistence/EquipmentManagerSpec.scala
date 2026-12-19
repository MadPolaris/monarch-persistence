package net.imadz.monarch.persistence

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.typed.PersistenceId
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.persistence.equipment.{EquipmentEvent, EquipmentLedgerState, EquipmentSerializer}
import net.imadz.monarch.persistence.equipment.EquipmentProtocol._
import net.imadz.monarch.persistence.equipment.{EquipmentManager, EquipmentSerialization}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import scala.concurrent.duration._

/** Issue #6 equipment manager: exact-sequence assertions, coded negatives. */
class EquipmentManagerSpec extends ScalaTestWithActorTestKit(
  ConfigFactory.parseString(
    """akka.persistence.journal.plugin = "akka.persistence.testkit.journal"
      |akka.persistence.snapshot-store.plugin = "akka.persistence.no-snapshot-store"
      |""".stripMargin)
      .withFallback(akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.load()))
    with AnyWordSpecLike with Matchers with org.scalatest.concurrent.Eventually {

  private def settings(capacity: Int = 1000, lock: FiniteDuration = 3.minutes,
      idle: FiniteDuration = 3.days) =
    EquipmentSettings(capacityItems = capacity, quotaLock = lock,
      minQuotaLock = 10.millis, feedbackAckTimeout = 200.millis, idleDeregisterAfter = idle)

  private def manager(s: EquipmentSettings,
      id: PersistenceId = PersistenceId.ofUniqueId(s"equipment-${java.util.UUID.randomUUID()}")) =
    testKit.spawn(EquipmentManager[String, String](id, "purchase", s, _.map(_ + "-done")))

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

  "event-sourced ledger recovery" should {
    "rebuild the book after restart; old delegate void, rebind re-issues fresh delegate" in {
      val id = PersistenceId.ofUniqueId(s"equipment-${java.util.UUID.randomUUID()}")
      val m1 = manager(settings(capacity = 10), id)
      val client = testKit.createTestProbe[ClientCommand[String, String]]()
      val reply = testKit.createTestProbe[Registered[String, String]]()
      m1 ! RegisterClient("purchase", "job-r1", 10, client.ref, reply.ref)
      val reg = reply.expectMessageType[Registered[String, String]]
      reg.quota shouldBe 10
      testKit.stop(m1)

      val m2 = manager(settings(capacity = 10), id)
      val state = testKit.createTestProbe[Option[ClientState]]()
      m2 ! GetClientState(reg.clientId, state.ref)
      state.expectMessage(Some(ClientState(reg.clientId, 10, 0, 10, 0)))
      // rebind: same client, same reservation, fresh delegate ref
      val reply2 = testKit.createTestProbe[Registered[String, String]]()
      m2 ! RegisterClient("purchase", "job-r1", 10, client.ref, reply2.ref)
      val reg2 = reply2.expectMessageType[Registered[String, String]]
      reg2.clientId shouldBe reg.clientId
      reg2.reservationId shouldBe reg.reservationId
      reg2.quota shouldBe 10
      reg2.equipmentDelegateRef.get should not be reg.equipmentDelegateRef.get
      // and the fresh delegate actually works end to end
      val submit = testKit.createTestProbe[SubmitReply]()
      reg2.equipmentDelegateRef.get ! SubmitTasks(reg2.clientId, reg2.reservationId.get,
        Seq("a", "b"), 8L, submit.ref)
      submit.expectMessage(SubmitAccepted(2, 8L))
      val feedback = client.expectMessageType[Feedback[String, String]]
      feedback.ackTo ! FeedbackAck(reg2.clientId, feedback.feedbackId)
      eventually {
        m2 ! GetClientState(reg.clientId, state.ref)
        state.expectMessage(Some(ClientState(reg.clientId, 10, 2, 8, 0))) // supply re-grants remaining 8
      }
    }
    "expire a lock whose deadline passed while down, by absolute time" in {
      val id = PersistenceId.ofUniqueId(s"equipment-${java.util.UUID.randomUUID()}")
      val m1 = manager(settings(capacity = 5, lock = 400.millis), id)
      val client = testKit.createTestProbe[ClientCommand[String, String]]()
      val reply = testKit.createTestProbe[Registered[String, String]]()
      m1 ! RegisterClient("purchase", "job-r2", 5, client.ref, reply.ref)
      val reg = reply.expectMessageType[Registered[String, String]]
      reg.quota shouldBe 5
      testKit.stop(m1)
      Thread.sleep(600) // deadline passes while the manager is down
      val m2 = manager(settings(capacity = 5, lock = 400.millis), id)
      val state = testKit.createTestProbe[Option[ClientState]]()
      // expiry is persisted on recovery: reserved back to 0, remaining intact
      eventually {
        m2 ! GetClientState(reg.clientId, state.ref)
        state.expectMessage(Some(ClientState(reg.clientId, 5, 0, 0, 0)))
      }
      // rebind re-grants a fresh slice instead of resurrecting the dead lock
      val reply2 = testKit.createTestProbe[Registered[String, String]]()
      m2 ! RegisterClient("purchase", "job-r2", 5, client.ref, reply2.ref)
      val reg2 = reply2.expectMessageType[Registered[String, String]]
      reg2.clientId shouldBe reg.clientId
      reg2.quota shouldBe 5
      reg2.reservationId should not be reg.reservationId
    }
    "retain in-flight occupancy after crash until coordinator reconciles" in {
      val id = PersistenceId.ofUniqueId(s"equipment-${java.util.UUID.randomUUID()}")
      val m1 = manager(settings(capacity = 4), id)
      val client = testKit.createTestProbe[ClientCommand[String, String]]()
      val reply = testKit.createTestProbe[Registered[String, String]]()
      m1 ! RegisterClient("purchase", "job-r3", 4, client.ref, reply.ref)
      val reg = reply.expectMessageType[Registered[String, String]]
      val submit = testKit.createTestProbe[SubmitReply]()
      reg.equipmentDelegateRef.get ! SubmitTasks(reg.clientId, reg.reservationId.get,
        Seq("a", "b", "c", "d"), 16L, submit.ref)
      submit.expectMessage(SubmitAccepted(4, 16L))
      client.expectMessageType[Feedback[String, String]] // never acked; crash now
      testKit.stop(m1)

      val m2 = manager(settings(capacity = 4), id)
      val state = testKit.createTestProbe[Option[ClientState]]()
      m2 ! GetClientState(reg.clientId, state.ref)
      // occupancy retained: not released, not fabricated complete
      state.expectMessage(Some(ClientState(reg.clientId, 4, 0, 0, 4)))
      val rec = testKit.createTestProbe[ReconcileReply]()
      m2 ! ReconcileCompleted(reg.clientId, reg.reservationId.get, rec.ref)
      rec.expectMessage(ReconcileReply(reg.clientId, reg.reservationId.get, None))
      m2 ! GetClientState(reg.clientId, state.ref)
      state.expectMessage(Some(ClientState(reg.clientId, 4, 4, 0, 0)))
      // idempotent replay
      m2 ! ReconcileCompleted(reg.clientId, reg.reservationId.get, rec.ref)
      rec.expectMessage(ReconcileReply(reg.clientId, reg.reservationId.get, None))
      // unknown reservation is coded, not silent
      m2 ! ReconcileCompleted(reg.clientId, "reservation-999", rec.ref)
      rec.expectMessage(ReconcileReply(reg.clientId, "reservation-999",
        Some(Codes.UnknownReservation)))
    }
    "pin serializer id and manifest; events and state round-trip exactly" in {
      val serializer = new EquipmentSerializer(testKit.system.toClassic
        .asInstanceOf[akka.actor.ExtendedActorSystem])
      serializer.identifier shouldBe 77102170
      val event = EquipmentEvent.QuotaReserved("reservation-7", "client-3", Some("req-1"),
        600, 2457600L, 123456789L, 123000000L)
      serializer.manifest(event) shouldBe "EE1"
      serializer.fromBinary(serializer.toBinary(event), "EE1") shouldBe event
      val state = EquipmentLedgerState(
        clients = Map("client-3" -> net.imadz.monarch.persistence.equipment.LedgerClient(
          "client-3", "job-1", "purchase", 600, 10, 5, 999L)),
        sequence = 7L)
      serializer.manifest(state) shouldBe "ES1"
      serializer.fromBinary(serializer.toBinary(state), "ES1") shouldBe state
      intercept[IllegalArgumentException](serializer.fromBinary(Array[Byte](1), "EE9"))
    }
  }
}

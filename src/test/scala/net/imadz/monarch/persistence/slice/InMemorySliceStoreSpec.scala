package net.imadz.monarch.persistence.slice

import net.imadz.monarch.domain._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

class InMemorySliceStoreSpec extends AnyWordSpec with Matchers {

  "InMemorySliceStore (P2 TestOnlySliceStore)" should {
    "be blocked from production wiring by ProductionWiringGuard (P2-N1)" in {
      val store = InMemorySliceStore[String](identity)
      ProductionWiringGuard.requireProductionSliceStore(store) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ProductionTestDoublesForbidden))
    }

    "seal, resolve, pin across multiple consumer hops idempotently, and GC only when all pins release (N13a/N13b)" in {
      val store = InMemorySliceStore[String](identity)
      val s1    = SliceId("slice-1")
      val hopA  = ExecutionTokenId("tok-hop-A")
      val hopB  = ExecutionTokenId("tok-hop-B")
      val items = Vector("item-1", "item-2", "item-3")

      val refA = store.sealSlice(s1, items, 300L, hopA).toOption.get
      refA.sliceId shouldBe s1
      refA.itemCount shouldBe 3L
      refA.amountMinor shouldBe 300L
      refA.digestAlgorithmVersion shouldBe SliceDigest.DigestAlgoVersion

      // Fork second hop pins same slice idempotently
      store.sealSlice(s1, items, 300L, hopB) shouldBe Right(refA)
      store.activePinsFor(s1) shouldBe Set(hopA, hopB)

      // Conflicting payload for same sliceId fails closed
      store.sealSlice(s1, Vector("tampered"), 300L, hopB) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.SliceDigestMismatch}:slice-1"))

      // Resolve succeeds and fails closed on tampered digest or unsupported algorithm
      store.resolve(refA) shouldBe Right(items)
      store.resolve(refA.copy(digest = "0" * 64)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.SliceDigestMismatch}:slice-1"))
      store.resolve(refA.copy(digestAlgorithmVersion = "md5-v0")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.SliceAlgoUnsupported}:md5-v0"))

      // GC blocked while both hops pinned
      store.tryGarbageCollect(s1) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.SlicePinnedUntilNextHopAck}:slice-1"))

      // Repeating confirmNextHopTerminal(hopA) NEVER clears hopB pin
      store.confirmNextHopTerminal(s1, hopA) shouldBe Right(())
      store.confirmNextHopTerminal(s1, hopA) shouldBe Right(())
      store.activePinsFor(s1) shouldBe Set(hopB)
      store.tryGarbageCollect(s1) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.SlicePinnedUntilNextHopAck}:slice-1"))

      // Confirming hopB allows GC; post-GC resolve returns Retryable(SLICE_NOT_AVAILABLE)
      store.confirmNextHopTerminal(s1, hopB) shouldBe Right(())
      store.activePinsFor(s1) shouldBe Set.empty
      store.tryGarbageCollect(s1) shouldBe Right(())
      store.retainedSliceCount shouldBe 0
      store.activePinsFor(s1) shouldBe Set.empty
      store.tryGarbageCollect(s1) shouldBe Right(())
      store.confirmNextHopTerminal(s1, hopB) shouldBe Right(())
      store.resolve(refA) shouldBe
        Left(RejectCode(RejectDisposition.Retryable, s"${CoreRejectCodes.SliceNotAvailable}:slice-1"))
    }

    "maintain atomic mutual exclusion between concurrent resolve and tryGarbageCollect (P2-N2)" in {
      val store  = InMemorySliceStore[String](identity)
      val pool   = Executors.newFixedThreadPool(2)
      val rounds = 50
      try {
        (1 to rounds).foreach { idx =>
          val sid = SliceId(s"slice-race-$idx")
          val hop = ExecutionTokenId(s"hop-$idx")
          val ref = store.sealSlice(sid, Vector(s"v-$idx"), idx.toLong, hop).toOption.get
          store.confirmNextHopTerminal(sid, hop) shouldBe Right(())

          val startLatch = new CountDownLatch(1)
          val doneLatch  = new CountDownLatch(2)
          @volatile var resolveOutcome: Either[RejectCode, Vector[String]] = null
          @volatile var gcOutcome: Either[RejectCode, Unit]                = null

          pool.submit(new Runnable {
            override def run(): Unit = {
              startLatch.await(5, TimeUnit.SECONDS)
              resolveOutcome = store.resolve(ref)
              doneLatch.countDown()
            }
          })
          pool.submit(new Runnable {
            override def run(): Unit = {
              startLatch.await(5, TimeUnit.SECONDS)
              gcOutcome = store.tryGarbageCollect(sid)
              doneLatch.countDown()
            }
          })

          startLatch.countDown()
          doneLatch.await(5, TimeUnit.SECONDS) shouldBe true
          gcOutcome shouldBe Right(())
          val validResolve =
            resolveOutcome == Right(Vector(s"v-$idx")) ||
              resolveOutcome == Left(RejectCode(RejectDisposition.Retryable, s"${CoreRejectCodes.SliceNotAvailable}:slice-race-$idx"))
          validResolve shouldBe true
        }
      } finally {
        pool.shutdownNow()
      }
    }
  }
}

package net.imadz.monarch.persistence.slice

import net.imadz.monarch.domain._

/** Thread-safe in-memory `SliceStore` implementation strictly for unit/integration testing (P2).
  *
  * Marked `TestOnlySliceStore` so `ProductionWiringGuard.requireProductionSliceStore` rejects
  * any accidental production wiring fail-closed (`PRODUCTION_TEST_DOUBLES_FORBIDDEN`).
  *
  * Enforces all P2 contract invariants under a single private monitor lock:
  *   1. Length-prefixed binary SHA-256 digest verification via `SliceDigest`
  *   2. Idempotent per-hop pinning (`confirmNextHopTerminal` never clears sibling consumer pins)
  *   3. Atomic mutual exclusion between `tryGarbageCollect` and concurrent `resolve`
  *   4. Collected/missing slices return `Retryable("SLICE_NOT_AVAILABLE:<id>")` (zero projection fallback)
  */
final class InMemorySliceStore[Item](serializeItem: Item => String)
    extends SliceStore[Item]
    with TestOnlySliceStore {
  import InMemorySliceStore.StoredSlice

  private val lock: AnyRef = new AnyRef
  private var entries: Map[SliceId, StoredSlice[Item]] = Map.empty

  override def sealSlice(
      sliceId: SliceId,
      items: Vector[Item],
      amountMinor: Long,
      consumerHopId: ExecutionTokenId
  ): Either[RejectCode, SliceRef] = lock.synchronized {
    val digest = SliceDigest.computeSha256(items, amountMinor, serializeItem)
    val ref = SliceRef(
      sliceId = sliceId,
      digestAlgorithmVersion = SliceDigest.DigestAlgoVersion,
      digest = digest,
      itemCount = items.size.toLong,
      amountMinor = amountMinor
    )
    entries.get(sliceId) match {
      case None =>
        entries = entries.updated(sliceId, StoredSlice(items, amountMinor, ref, Set(consumerHopId)))
        Right(ref)
      case Some(existing) if existing.ref == ref =>
        entries = entries.updated(sliceId, existing.copy(pins = existing.pins + consumerHopId))
        Right(existing.ref)
      case Some(_) =>
        Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.SliceDigestMismatch}:${sliceId.value}"))
    }
  }

  override def resolve(ref: SliceRef): Either[RejectCode, Vector[Item]] = lock.synchronized {
    entries.get(ref.sliceId) match {
      case None =>
        Left(CoreRejectCodes.retryable(s"${CoreRejectCodes.SliceNotAvailable}:${ref.sliceId.value}"))
      case Some(stored) =>
        SliceDigest.verify(ref, stored.items, stored.amountMinor, serializeItem)
    }
  }

  override def confirmNextHopTerminal(
      sliceId: SliceId,
      consumerHopId: ExecutionTokenId
  ): Either[RejectCode, Unit] = lock.synchronized {
    entries.get(sliceId).foreach { stored =>
      entries = entries.updated(sliceId, stored.copy(pins = stored.pins - consumerHopId))
    }
    Right(())
  }

  override def tryGarbageCollect(sliceId: SliceId): Either[RejectCode, Unit] = lock.synchronized {
    entries.get(sliceId) match {
      case None =>
        Right(())
      case Some(stored) if stored.pins.nonEmpty =>
        Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.SlicePinnedUntilNextHopAck}:${sliceId.value}"))
      case Some(_) =>
        entries = entries.removed(sliceId)
        Right(())
    }
  }

  def retainedSliceCount: Int = lock.synchronized(entries.size)

  def activePinsFor(sliceId: SliceId): Set[ExecutionTokenId] =
    lock.synchronized(entries.get(sliceId).map(_.pins).getOrElse(Set.empty))
}

object InMemorySliceStore {
  private final case class StoredSlice[Item](
      items: Vector[Item],
      amountMinor: Long,
      ref: SliceRef,
      pins: Set[ExecutionTokenId]
  )

  def apply[Item](serializeItem: Item => String): InMemorySliceStore[Item] =
    new InMemorySliceStore[Item](serializeItem)
}

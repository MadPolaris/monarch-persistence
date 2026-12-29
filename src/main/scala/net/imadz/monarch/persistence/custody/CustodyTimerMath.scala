package net.imadz.monarch.persistence.custody

import scala.concurrent.duration._

/** Single-source overflow-safe timer arithmetic shared by all Wave 2b4 custody EventSourcedBehavior shells (`R-36`).
  *
  * Eliminates per-aggregate copies of deadline saturation, clock-rollback protection, and Akka one-shot timer upper
  * delay clamping so timer boundary invariants are verified once at 100% mutation kill rate.
  */
private[custody] object CustodyTimerMath {

  val MaxTimerDelayMillis: Long = 1.day.toMillis

  def safeDeadlineMillis(startedAtMillis: Long, timeoutMillis: Long): Long =
    if (startedAtMillis > Long.MaxValue - timeoutMillis) Long.MaxValue
    else startedAtMillis + timeoutMillis

  def safeRemainingDelayMillis(
      startedAtMillis: Long,
      deadlineMillis: Long,
      nowMs: Long,
      timeoutMillis: Long
  ): Long = {
    val rawDelay =
      if (nowMs < startedAtMillis) timeoutMillis
      else if (nowMs >= deadlineMillis) 1L
      else deadlineMillis - nowMs
    math.min(rawDelay, MaxTimerDelayMillis)
  }

  def safeDelayMillis(targetAtMs: Long, nowMs: Long): Long =
    if (targetAtMs <= nowMs) 1L
    else {
      val diff = targetAtMs - nowMs
      if (diff < 0L) MaxTimerDelayMillis else math.min(diff, MaxTimerDelayMillis)
    }
}

package net.imadz.monarch.persistence.custody

import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.duration._

final class CustodyTimerMathSpec extends AnyFunSuite {

  test("safeDeadlineMillis handles exact saturation boundary and normal addition without 64-bit overflow") {
    assert(CustodyTimerMath.safeDeadlineMillis(1000L, 500L) == 1500L)
    assert(CustodyTimerMath.safeDeadlineMillis(Long.MaxValue - 500L, 500L) == Long.MaxValue)
    assert(CustodyTimerMath.safeDeadlineMillis(Long.MaxValue - 500L, 501L) == Long.MaxValue)
    assert(CustodyTimerMath.safeDeadlineMillis(Long.MaxValue - 501L, 500L) == Long.MaxValue - 1L)
  }

  test("safeRemainingDelayMillis covers rollback, exact start/deadline boundaries, saturation, and max cap") {
    val maxCap = CustodyTimerMath.MaxTimerDelayMillis
    assert(maxCap == 1.day.toMillis)
    // Clock rollback (nowMs < startedAtMillis) re-arms with timeoutMillis (capped at MaxTimerDelayMillis)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 999L, 500L) == 500L)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1000L + 10.days.toMillis, 500L, 10.days.toMillis) == maxCap)
    // Exact boundary nowMs == startedAtMillis uses deadline - nowMs (important when deadline saturated at Long.MaxValue)
    assert(
      CustodyTimerMath.safeRemainingDelayMillis(
        startedAtMillis = Long.MaxValue - 100L,
        deadlineMillis = Long.MaxValue,
        nowMs = Long.MaxValue - 100L,
        timeoutMillis = 500L
      ) == 100L
    )
    // Mid-window positive remaining delay & exact deadline - 1
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 1200L, 500L) == 300L)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 1499L, 500L) == 1L)
    // At or past deadline returns 1L immediately
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 1500L, 500L) == 1L)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 2000L, 500L) == 1L)
    // Exact MaxTimerDelayMillis boundary and overflow cap
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1000L + maxCap, 1000L, maxCap) == maxCap)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1000L + maxCap + 1L, 1000L, maxCap + 1L) == maxCap)
  }

  test("safeDelayMillis covers past/equal target, normal diff, signed wraparound, and exact max cap") {
    val maxCap = CustodyTimerMath.MaxTimerDelayMillis
    assert(CustodyTimerMath.safeDelayMillis(99L, 100L) == 1L)
    assert(CustodyTimerMath.safeDelayMillis(100L, 100L) == 1L)
    assert(CustodyTimerMath.safeDelayMillis(105L, 100L) == 5L)
    assert(CustodyTimerMath.safeDelayMillis(100L + maxCap, 100L) == maxCap)
    assert(CustodyTimerMath.safeDelayMillis(100L + maxCap + 1L, 100L) == maxCap)
    assert(CustodyTimerMath.safeDelayMillis(Long.MaxValue, -10L) == maxCap)
  }
}

package net.imadz.monarch.persistence.readside

import akka.NotUsed
import akka.stream.{Attributes, Outlet, SourceShape}
import akka.stream.scaladsl.Source
import akka.stream.stage.{GraphStage, GraphStageLogic, OutHandler}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.ReadSideApiJsonCodecs._
import play.api.libs.EventSource

import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.util.Try

/** Subscription handle returned by `ReadSideSseHub.openStream`. */
final case class SseStreamSubscription(
    clientId: String,
    phase: SseClientPhase,
    source: Source[EventSource.Event, NotUsed]
)

private[readside] sealed trait SseEnqueueOutcome
private[readside] object SseEnqueueOutcome {
  case object Enqueued extends SseEnqueueOutcome
  case object Overflowed extends SseEnqueueOutcome
  case object Closed extends SseEnqueueOutcome
}

private[readside] sealed trait SsePollResult
private[readside] object SsePollResult {
  final case class Emit(event: EventSource.Event) extends SsePollResult
  case object Empty extends SsePollResult
  case object Complete extends SsePollResult
}

private[readside] final case class SseChannelBuffer(
    catchUp: Vector[EventSource.Event],
    live: Vector[EventSource.Event],
    terminalEvent: Option[EventSource.Event],
    closed: Boolean
)

/** Lock-free bounded per-client SSE buffer (`AtomicReference` over immutable `SseChannelBuffer`, zero `var`, zero
  * `mutable`, exact `maxLiveCapacity` without hidden Akka `preMaterialize` buffers).
  */
private[readside] final class SseSubscriberChannel(
    maxLiveCapacity: Int,
    initialBuffer: SseChannelBuffer
) {
  private val bufRef = new AtomicReference[SseChannelBuffer](initialBuffer)
  private val signalRef = new AtomicReference[Option[() => Unit]](None)

  def attachSignal(trigger: () => Unit): Unit = {
    signalRef.set(Some(trigger))
    val cur = bufRef.get()
    if (cur.catchUp.nonEmpty || cur.live.nonEmpty || cur.terminalEvent.nonEmpty || cur.closed) {
      trigger()
    }
  }

  @annotation.tailrec
  def enqueueLive(event: EventSource.Event, fallbackEvent: => EventSource.Event): SseEnqueueOutcome = {
    val cur = bufRef.get()
    if (cur.closed) {
      SseEnqueueOutcome.Closed
    } else if (cur.live.size >= maxLiveCapacity) {
      val next = cur.copy(live = Vector.empty, terminalEvent = Some(fallbackEvent), closed = true)
      if (bufRef.compareAndSet(cur, next)) {
        fireSignal()
        SseEnqueueOutcome.Overflowed
      } else {
        enqueueLive(event, fallbackEvent)
      }
    } else {
      val next = cur.copy(live = cur.live :+ event)
      if (bufRef.compareAndSet(cur, next)) {
        fireSignal()
        SseEnqueueOutcome.Enqueued
      } else {
        enqueueLive(event, fallbackEvent)
      }
    }
  }

  @annotation.tailrec
  def terminateWith(event: EventSource.Event): Boolean = {
    val cur = bufRef.get()
    if (cur.closed) false
    else {
      val next = cur.copy(live = Vector.empty, terminalEvent = Some(event), closed = true)
      if (bufRef.compareAndSet(cur, next)) {
        fireSignal()
        true
      } else {
        terminateWith(event)
      }
    }
  }

  def close(): Unit = {
    val _ = bufRef.updateAndGet(_.copy(closed = true))
    fireSignal()
  }

  @annotation.tailrec
  def pollNext(): SsePollResult = {
    val cur = bufRef.get()
    cur.catchUp.headOption match {
      case Some(head) =>
        val next = cur.copy(catchUp = cur.catchUp.drop(1))
        if (bufRef.compareAndSet(cur, next)) SsePollResult.Emit(head) else pollNext()
      case None =>
        pollLiveOrTerminal(cur)
    }
  }

  private def pollLiveOrTerminal(cur: SseChannelBuffer): SsePollResult =
    cur.live.headOption match {
      case Some(head) =>
        val next = cur.copy(live = cur.live.drop(1))
        if (bufRef.compareAndSet(cur, next)) SsePollResult.Emit(head) else pollNext()
      case None =>
        cur.terminalEvent match {
          case Some(term) =>
            val next = cur.copy(terminalEvent = None)
            if (bufRef.compareAndSet(cur, next)) SsePollResult.Emit(term) else pollNext()
          case None =>
            if (cur.closed) SsePollResult.Complete else SsePollResult.Empty
        }
    }

  private def fireSignal(): Unit =
    signalRef.get().foreach(_.apply())
}

/** Native Akka Streams `GraphStage` reading from `SseSubscriberChannel`:
  *   - Immune to downstream `Keep.right` materialized-value pruning (`Play Results.Ok.chunked` & `runWith(TestSink)`).
  *   - Guaranteed `postStop()` disconnect cleanup when client completes, cancels, or drops the TCP connection.
  */
private[readside] final class SseChannelSourceStage(
    channel: SseSubscriberChannel,
    onStop: () => Unit
) extends GraphStage[SourceShape[EventSource.Event]] {

  val out: Outlet[EventSource.Event] = Outlet("SseChannelSource.out")
  override val shape: SourceShape[EventSource.Event] = SourceShape(out)

  override def createLogic(inheritedAttributes: Attributes): GraphStageLogic =
    new GraphStageLogic(shape) with OutHandler {
      private def drainIfAvailable(): Unit =
        if (isAvailable(out)) {
          channel.pollNext() match {
            case SsePollResult.Emit(ev) => push(out, ev)
            case SsePollResult.Complete => completeStage()
            case SsePollResult.Empty => ()
          }
        }

      override def preStart(): Unit = {
        val cb = getAsyncCallback[Unit](_ => drainIfAvailable())
        channel.attachSignal(() => cb.invoke(()))
      }

      override def onPull(): Unit = drainIfAvailable()

      override def postStop(): Unit = onStop()

      setHandler(out, this)
    }
}

private[readside] final case class ActiveSseSubscriber(
    clientId: String,
    phase: SseClientPhase,
    channel: SseSubscriberChannel
)

private[readside] final case class SseHubInternalState(
    retentionFloorSeq: Long,
    lastServedSeq: Long,
    ringBuffer: Vector[SsePatchEnvelope],
    subscribers: Map[String, ActiveSseSubscriber]
) {
  def seqWindow: SseSeqWindow = SseSeqWindow(retentionFloorSeq, lastServedSeq)
  def activeCount: Long = subscribers.size.toLong
}

/** Non-blocking Akka Streams + Play `EventSource` SSE hub (`wave_2b2/readside_api_sse_stream.ears`):
  *   - Maintains a bounded ring buffer of full-row `SsePatchEnvelope`s (`patchBufferSize`) tracking
  *     `retentionFloorSeq <= lastServedSeq`.
  *   - Supports `lastSeenSeq` query / `Last-Event-ID` header catch-up, emitting `snapshot-required` on retention gap.
  *   - Uses lock-free `SseSubscriberChannel` + native Akka `GraphStage` so slow clients transition to `SlowFallback`,
  *     receive a terminal `snapshot-required` event, and close WITHOUT ever backpressuring the projection.
  */
final class ReadSideSseHub(
    val config: ReadSideApiConfig,
    initialLastServedSeq: Long = 0L,
    clockMillis: () => Long = () => System.currentTimeMillis()
) {

  private val initSeq: Long = math.max(0L, initialLastServedSeq)
  private val publishMonitor = new Object
  private val stateRef = new AtomicReference[SseHubInternalState](
    SseHubInternalState(
      retentionFloorSeq = initSeq,
      lastServedSeq = initSeq,
      ringBuffer = Vector.empty,
      subscribers = Map.empty
    )
  )

  def seqWindow: SseSeqWindow = stateRef.get().seqWindow

  def activeClientCount: Long = stateRef.get().activeCount

  def subscriberPhase(clientId: String): Option[SseClientPhase] =
    stateRef.get().subscribers.get(clientId).map(_.phase)

  /** Advances the hub watermark monotonically (e.g. after startup recovery) without dropping buffered patches. */
  def syncWatermark(seq: Long): Unit =
    if (seq > 0L) {
      val _ = stateRef.updateAndGet { cur =>
        if (seq <= cur.lastServedSeq) cur
        else if (cur.ringBuffer.isEmpty) cur.copy(retentionFloorSeq = seq, lastServedSeq = seq)
        else cur.copy(lastServedSeq = seq)
      }
    }

  /** Records a committed sequence that produced no row patch, advancing both `lastServedSeq` and `retentionFloorSeq` so
    * reconnecting clients are directed to `/monitor/snapshot` rather than silently skipping an unbuffered seq.
    */
  def recordUnbufferedSeq(seq: Long): Unit =
    if (seq > 0L) {
      publishMonitor.synchronized {
        val before = stateRef.get()
        if (seq > before.lastServedSeq) {
          val updated = stateRef.updateAndGet { cur =>
            if (seq <= cur.lastServedSeq) cur
            else
              cur.copy(
                ringBuffer = Vector.empty,
                retentionFloorSeq = math.max(cur.retentionFloorSeq, seq),
                lastServedSeq = seq
              )
          }
          val gapEv =
            toSnapshotRequiredEvent(ReadSideApiConstants.SseReasonGap, before.lastServedSeq, updated.seqWindow)
          updated.subscribers.values.foreach { sub =>
            if (sub.phase == SseClientPhase.Streaming) {
              if (sub.channel.terminateWith(gapEv)) markSnapshotRequired(sub.clientId, sub.channel)
              else disconnectChannel(sub.clientId, sub.channel)
            }
          }
        }
      }
    }

  /** Appends a full-row patch into the bounded ring buffer and fans out non-blockingly to all `Streaming` subscribers.
    * Serialized by `publishMonitor` so ring buffer and per-subscriber channels observe strictly monotonic order.
    */
  def publish(patch: SsePatchEnvelope): Unit =
    publishMonitor.synchronized {
      val updated = stateRef.updateAndGet(cur => appendToRing(cur, patch))
      val sseEvent = toPatchEvent(patch)
      updated.subscribers.values.foreach { sub =>
        if (sub.phase == SseClientPhase.Streaming) {
          deliverToSubscriber(sub, sseEvent, updated.seqWindow)
        }
      }
    }

  /** Opens an SSE stream for a validated `MonitorReadOnly` request using `ReadSideApiStateMachine.evaluateSseStream`.
    */
  def openStream(
      serverState: ReadSideApiState,
      lastSeenSeqOpt: Option[Long],
      clientIdOpt: Option[String] = None
  ): Either[RejectCode, SseStreamSubscription] = {
    val clientId = clientIdOpt.filter(_.trim.nonEmpty).getOrElse(UUID.randomUUID().toString)
    attemptRegister(serverState, clientId, lastSeenSeqOpt).map { case (phase, channel) =>
      val stageSource = Source.fromGraph(new SseChannelSourceStage(channel, () => disconnectChannel(clientId, channel)))
      val src = phase match {
        case SseClientPhase.SnapshotRequired => stageSource
        case _ => stageSource.keepAlive(config.sseHeartbeatInterval, () => toHeartbeatEvent())
      }
      SseStreamSubscription(clientId, phase, src.withAttributes(Attributes.inputBuffer(1, 1)))
    }
  }

  /** Disconnects a single SSE subscriber cleanly and decrements `activeClientCount`. */
  def disconnect(clientId: String): Unit =
    removeSubscriber(clientId).foreach(_.channel.close())

  /** Disconnects all active SSE subscribers immediately (invoked on `ReadSideServer.stop()`). */
  def disconnectAll(): Unit = {
    val prev = stateRef.getAndUpdate(cur => cur.copy(subscribers = Map.empty))
    prev.subscribers.values.foreach(_.channel.close())
  }

  /** Parses optional `lastSeenSeq` query / `Last-Event-ID` header fail-closed (`SSE_INVALID_LAST_SEEN_SEQ_400`). */
  def parseLastSeenSeq(
      queryParam: Option[String],
      lastEventIdHeader: Option[String]
  ): Either[RejectCode, Option[Long]] = {
    val rawOpt = queryParam.map(_.trim).filter(_.nonEmpty).orElse(lastEventIdHeader.map(_.trim).filter(_.nonEmpty))
    rawOpt match {
      case None => Right(None)
      case Some(raw) =>
        Try(raw.toLong).toEither.left
          .map(_ => CoreRejectCodes.harmless(ReadSideApiRejectCodes.SseInvalidLastSeenSeq400))
          .map(Some.apply)
    }
  }

  @annotation.tailrec
  private def attemptRegister(
      serverState: ReadSideApiState,
      clientId: String,
      lastSeenSeqOpt: Option[Long]
  ): Either[RejectCode, (SseClientPhase, SseSubscriberChannel)] = {
    val cur = stateRef.get()
    val effectiveLastSeen = lastSeenSeqOpt.getOrElse(cur.lastServedSeq)
    val evalState = buildEvalState(serverState, cur, clientId)
    val evalReq = ApiSseEvaluationRequest(
      httpMethod = ReadSideApiConstants.MethodGet,
      requestBodyBytes = 0L,
      tokenValid = true,
      tokenRole = ReadSideTokenRole.MonitorReadOnly,
      sseOp = ApiSseOp.Connect,
      lastSeenSeq = effectiveLastSeen,
      clientQueueFull = false
    )
    ReadSideApiStateMachine.evaluateSseStream(evalState, evalReq) match {
      case ReadSideApiOutcome.Rejected(code) => Left(code)
      case ReadSideApiOutcome.Transitioned(_, _, nextApiState) =>
        val nextPhase = nextApiState.sseClientPhase
        val channel = buildInitialChannel(nextPhase, cur, effectiveLastSeen)
        val replaced = cur.subscribers.get(clientId)
        val sub = ActiveSseSubscriber(clientId, nextPhase, channel)
        val nextHub = cur.copy(subscribers = cur.subscribers.updated(clientId, sub))
        if (stateRef.compareAndSet(cur, nextHub)) {
          replaced.foreach(_.channel.close())
          Right((nextPhase, channel))
        } else attemptRegister(serverState, clientId, lastSeenSeqOpt)
      case ReadSideApiOutcome.SucceededEmpty(nextApiState) =>
        val channel = buildInitialChannel(nextApiState.sseClientPhase, cur, effectiveLastSeen)
        Right((nextApiState.sseClientPhase, channel))
    }
  }

  private def buildInitialChannel(
      phase: SseClientPhase,
      hub: SseHubInternalState,
      effectiveLastSeen: Long
  ): SseSubscriberChannel = {
    val initBuf = phase match {
      case SseClientPhase.SnapshotRequired =>
        val gapEv = toSnapshotRequiredEvent(ReadSideApiConstants.SseReasonGap, effectiveLastSeen, hub.seqWindow)
        SseChannelBuffer(Vector.empty, Vector.empty, Some(gapEv), closed = true)
      case _ =>
        val catchUp = hub.ringBuffer.filter(_.seq > effectiveLastSeen).map(toPatchEvent)
        SseChannelBuffer(catchUp, Vector.empty, None, closed = false)
    }
    new SseSubscriberChannel(config.sseClientQueueCapacity, initBuf)
  }

  private def buildEvalState(
      serverState: ReadSideApiState,
      hub: SseHubInternalState,
      clientId: String
  ): ReadSideApiState =
    serverState match {
      case stopped: ReadSideApiState.Stopped =>
        stopped.copy(seqWindow = hub.seqWindow)
      case running: ReadSideApiState.Running =>
        val existingPhase = hub.subscribers.get(clientId).map(_.phase).getOrElse(SseClientPhase.Disconnected)
        val session = existingPhase match {
          case SseClientPhase.Disconnected => SseSessionRegion.Disconnected(hub.activeCount)
          case SseClientPhase.Streaming => SseSessionRegion.Streaming(hub.activeCount)
          case SseClientPhase.SnapshotRequired => SseSessionRegion.SnapshotRequired(hub.activeCount)
          case SseClientPhase.SlowFallback => SseSessionRegion.SlowFallback(hub.activeCount)
        }
        running.copy(seqWindow = hub.seqWindow, sseSession = session)
    }

  private[readside] def deliverToSubscriber(
      sub: ActiveSseSubscriber,
      event: EventSource.Event,
      window: SseSeqWindow
  ): Unit = {
    def fallbackEv: EventSource.Event =
      toSnapshotRequiredEvent(ReadSideApiConstants.SseReasonSlowClient, window.lastServedSeq, window)
    sub.channel.enqueueLive(event, fallbackEv) match {
      case SseEnqueueOutcome.Enqueued => ()
      case SseEnqueueOutcome.Overflowed => markSlowFallback(sub.clientId, sub.channel)
      case SseEnqueueOutcome.Closed => disconnectChannel(sub.clientId, sub.channel)
    }
  }

  private[readside] def markSnapshotRequired(clientId: String, expectedChannel: SseSubscriberChannel): Unit = {
    val _ = stateRef.updateAndGet { cur =>
      cur.subscribers.get(clientId) match {
        case Some(existing) if existing.channel eq expectedChannel =>
          cur.copy(subscribers =
            cur.subscribers.updated(clientId, existing.copy(phase = SseClientPhase.SnapshotRequired))
          )
        case _ => cur
      }
    }
  }

  private[readside] def markSlowFallback(clientId: String, expectedChannel: SseSubscriberChannel): Unit = {
    val _ = stateRef.updateAndGet { cur =>
      cur.subscribers.get(clientId) match {
        case Some(existing) if existing.channel eq expectedChannel =>
          cur.copy(subscribers = cur.subscribers.updated(clientId, existing.copy(phase = SseClientPhase.SlowFallback)))
        case _ => cur
      }
    }
  }

  private def appendToRing(cur: SseHubInternalState, patch: SsePatchEnvelope): SseHubInternalState = {
    val nextLast = math.max(cur.lastServedSeq, patch.seq)
    val appended = cur.ringBuffer :+ patch
    if (appended.size <= config.ssePatchBufferSize) {
      cur.copy(lastServedSeq = nextLast, ringBuffer = appended)
    } else {
      val trimmed = appended.drop(appended.size - config.ssePatchBufferSize)
      val nextFloor = trimmed.headOption.map(_.seq).getOrElse(nextLast)
      cur.copy(
        retentionFloorSeq = math.max(cur.retentionFloorSeq, nextFloor),
        lastServedSeq = nextLast,
        ringBuffer = trimmed
      )
    }
  }

  private def disconnectChannel(clientId: String, expectedChannel: SseSubscriberChannel): Unit =
    removeMatchingSubscriber(clientId, expectedChannel).foreach(_.channel.close())

  @annotation.tailrec
  private def removeMatchingSubscriber(
      clientId: String,
      expectedChannel: SseSubscriberChannel
  ): Option[ActiveSseSubscriber] = {
    val cur = stateRef.get()
    cur.subscribers.get(clientId) match {
      case Some(sub) if sub.channel eq expectedChannel =>
        val next = cur.copy(subscribers = cur.subscribers.removed(clientId))
        if (stateRef.compareAndSet(cur, next)) Some(sub)
        else removeMatchingSubscriber(clientId, expectedChannel)
      case _ => None
    }
  }

  @annotation.tailrec
  private def removeSubscriber(clientId: String): Option[ActiveSseSubscriber] = {
    val cur = stateRef.get()
    cur.subscribers.get(clientId) match {
      case None => None
      case someSub @ Some(_) =>
        val next = cur.copy(subscribers = cur.subscribers.removed(clientId))
        if (stateRef.compareAndSet(cur, next)) someSub
        else removeSubscriber(clientId)
    }
  }

  private def toPatchEvent(patch: SsePatchEnvelope): EventSource.Event =
    EventSource.Event(
      data = encode(patch),
      id = Some(patch.seq.toString),
      name = Some(ReadSideApiConstants.SseEventPatch)
    )

  private def toSnapshotRequiredEvent(reason: String, lastSeenSeq: Long, window: SseSeqWindow): EventSource.Event =
    EventSource.Event(
      data = encode(
        SseSnapshotRequiredPayload(
          reason = reason,
          lastSeenSeq = lastSeenSeq,
          retentionFloorSeq = window.retentionFloorSeq,
          lastServedSeq = window.lastServedSeq,
          snapshotPath = ReadSideApiConstants.SnapshotPath
        )
      ),
      id = Some(window.lastServedSeq.toString),
      name = Some(ReadSideApiConstants.SseEventSnapshotRequired)
    )

  private[readside] def toHeartbeatEvent(): EventSource.Event =
    EventSource.Event(
      data = encode(SseHeartbeatPayload(stateRef.get().lastServedSeq, clockMillis())),
      id = None,
      name = Some(ReadSideApiConstants.SseEventHeartbeat)
    )
}

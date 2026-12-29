package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.DeliveryTransferCommand._

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration._

/** Shared live-actor harness wiring ALL 13 locked Wave 2b4 `DeliveryTransfer` Contract TCKs to the real
  * `DeliveryTransfer` EventSourcedBehavior (zero mocks, zero snapshot shortcuts, R-31 PersistenceTestKit journal
  * deltas).
  */
private[custody] object DeliveryTransferTckHarness {

  final case class TransferSeed(
      custodyStage: String,
      destBinding: String,
      verificationStatus: String,
      driverHookActive: Boolean,
      itemCount: Long,
      amountMinor: Long,
      attemptEpoch: Long,
      divertCount: Long,
      hasConveyanceUnit: Boolean,
      maxDivertsOverride: Option[Long] = None
  )

  final case class SeededTransfer(
      transferId: TransferId,
      ref: ActorRef[DeliveryTransferCommand],
      clockMs: AtomicLong,
      settings: DeliveryTransferSettings,
      currentReservationId: CustodyReservationId
  )

  val SourceLoc: CustodyLocationRef = CustodyLocationRef("loc-src-area-01")
  val InitialDestLoc: CustodyLocationRef = CustodyLocationRef("loc-dst-pool-01")
  val DefaultLeaseTtlMs: Long = 60000L
  val DefaultUnit: ConveyanceUnitId = ConveyanceUnitId("conv-unit-l2-01")
  val SeedKey: CustodyKey = CustodyKey("ckey-seed-01")
  val SeedOpsActor: ControlActorContext =
    ControlActorContext("tck-ops", ControlPlaneRole.ControlOperator, "tck-seed-verify")

  private val idCounter = new AtomicLong(1L)

  private val TestConfig =
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.load("custody-reference.conf"))

  def newTestKit(name: String): ActorTestKit = ActorTestKit(name, TestConfig)

  def makeSettings(maxDiverts: Long): DeliveryTransferSettings =
    DeliveryTransferSettings
      .create(
        acquireTimeout = 30.seconds,
        depositTimeout = 30.seconds,
        maxDiverts = maxDiverts,
        snapshotEvery = 200,
        keepNSnapshots = 2
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)

  def actorFor(authorized: Boolean, operatorPresent: Boolean, reasonPresent: Boolean): ControlActorContext =
    ControlActorContext(
      operatorId = if (operatorPresent) "ops-tck-01" else "   ",
      role = if (authorized) ControlPlaneRole.ControlOperator else ControlPlaneRole.MonitorReadOnly,
      reason = if (reasonPresent) "tck-audit-reason" else "   "
    )

  def sendView(
      testKit: ActorTestKit,
      ref: ActorRef[DeliveryTransferCommand],
      build: ActorRef[Either[RejectCode, DeliveryTransferView]] => DeliveryTransferCommand
  ): Either[RejectCode, DeliveryTransferView] = {
    val probe = testKit.createTestProbe[Either[RejectCode, DeliveryTransferView]]()
    ref ! build(probe.ref)
    probe.receiveMessage()
  }

  def queryView(testKit: ActorTestKit, ref: ActorRef[DeliveryTransferCommand]): DeliveryTransferView = {
    val probe = testKit.createTestProbe[DeliveryTransferView]()
    ref ! GetTransferSnapshot(probe.ref)
    probe.receiveMessage()
  }

  def persistedCount(testKit: ActorTestKit, transferId: TransferId): Int =
    PersistenceTestKit(testKit.system).persistedInStorage(DeliveryTransfer.persistenceIdFor(transferId)).size

  def persistedDeltaNames(testKit: ActorTestKit, transferId: TransferId, beforeCount: Int): Vector[String] =
    PersistenceTestKit(testKit.system)
      .persistedInStorage(DeliveryTransfer.persistenceIdFor(transferId))
      .toVector
      .drop(beforeCount)
      .map(_.getClass.getSimpleName)

  def canonicalItemCount(v: DeliveryTransferView): Long =
    if (v.custodyStage == DeliveryTransferStageNames.Uninitialized) 1L else v.itemCount

  def seedTransfer(testKit: ActorTestKit, s: TransferSeed): SeededTransfer = {
    val seq = idCounter.getAndIncrement()
    val transferId = TransferId(s"xfer-tck-$seq")
    val clockMs = new AtomicLong(1000000L)
    val maxDiverts = s.maxDivertsOverride.getOrElse(math.max(s.divertCount + 5L, 5L))
    val settings = makeSettings(maxDiverts)
    var ref = spawnActor(testKit, transferId, settings, clockMs, autoArmDriverOnRecovery = false)
    var currentResId = CustodyReservationId(s"res-init-$seq")

    def mustRight(res: Either[RejectCode, DeliveryTransferView], step: String): DeliveryTransferView =
      res.fold(e => throw new IllegalStateException(s"Seed step '$step' failed: $e"), identity)

    def doPlan(): Unit = {
      val proof = DestinationReservationProof(currentResId, clockMs.get() + DefaultLeaseTtlMs)
      val unitOpt = if (s.hasConveyanceUnit) Some(DefaultUnit) else None
      val _ = mustRight(
        sendView(
          testKit,
          ref,
          r =>
            PlanTransferCommand(
              transferId = transferId,
              processBatchId = ProcessBatchId(s"pb-tck-$seq"),
              workOrderId = WorkOrderId(s"wo-tck-$seq"),
              lotId = LotId(s"lot-tck-$seq"),
              sourceLocation = SourceLoc,
              destLocation = InitialDestLoc,
              destinationReservation = Some(proof),
              itemCount = s.itemCount,
              amountMinor = s.amountMinor,
              conveyanceUnitId = unitOpt,
              replyTo = r
            )
        ),
        "plan"
      )
    }

    def doBeginAcquire(): Unit = {
      val _ = mustRight(
        sendView(testKit, ref, r => BeginAcquireCommand(transferId, sourceReadyForUnload = true, r)),
        "begin-acquire"
      )
    }

    def doAcquired(): Unit = {
      val _ = mustRight(
        sendView(
          testKit,
          ref,
          r => RecordMaterialAcquiredCommand(transferId, attemptEpoch = 1L, sourceDepartureConfirmed = true, r)
        ),
        "material-acquired"
      )
    }

    def doDiverts(count: Long): Unit =
      (1L to count).foreach { idx =>
        val _ = mustRight(
          sendView(
            testKit,
            ref,
            r => RecordReservationLostInTransitCommand(transferId, currentResId, s"seed-lost-$idx", r)
          ),
          s"seed-lost-$idx"
        )
        val nextRes = CustodyReservationId(s"res-div-$seq-$idx")
        val nextLoc = CustodyLocationRef(s"loc-dst-div-$idx")
        val nextProof = DestinationReservationProof(nextRes, clockMs.get() + DefaultLeaseTtlMs)
        val _ = mustRight(
          sendView(testKit, ref, r => BindDivertedReservationCommand(transferId, nextLoc, Some(nextProof), r)),
          s"seed-divert-$idx"
        )
        currentResId = nextRes
      }

    def doBeginDeposit(): Unit = {
      val _ = mustRight(
        sendView(testKit, ref, r => BeginDepositCommand(transferId, SeedKey, r)),
        "begin-deposit"
      )
    }

    def simulatePostCrashIfNeeded(): Unit =
      if (!s.driverHookActive && s.verificationStatus == TransferVerificationStatusNames.Clear) {
        testKit.stop(ref)
        ref = spawnActor(testKit, transferId, settings, clockMs, autoArmDriverOnRecovery = false)
      }

    s.custodyStage match {
      case DeliveryTransferStageNames.Uninitialized => ()
      case DeliveryTransferStageNames.Planned =>
        doPlan()
      case DeliveryTransferStageNames.Acquiring =>
        doPlan()
        doBeginAcquire()
        if (s.verificationStatus == TransferVerificationStatusNames.VerificationRequired) {
          val _ = mustRight(
            sendView(testKit, ref, r => RecordAcquireFaultCommand(transferId, 1L, "seed-acq-fault", r)),
            "seed-acq-fault"
          )
        } else {
          simulatePostCrashIfNeeded()
        }
      case DeliveryTransferStageNames.InTransit =>
        doPlan()
        doBeginAcquire()
        doAcquired()
        doDiverts(s.divertCount)
        if (s.destBinding == TransferDestBindingNames.Unbound) {
          val _ = mustRight(
            sendView(
              testKit,
              ref,
              r => RecordReservationLostInTransitCommand(transferId, currentResId, "seed-res-lost", r)
            ),
            "seed-unbound"
          )
        }
        if (s.verificationStatus == TransferVerificationStatusNames.VerificationRequired) {
          val _ = mustRight(
            sendView(testKit, ref, r => RecordInTransitFaultCommand(transferId, 1L, "seed-transit-fault", r)),
            "seed-transit-fault"
          )
        } else {
          simulatePostCrashIfNeeded()
        }
      case DeliveryTransferStageNames.Depositing =>
        doPlan()
        doBeginAcquire()
        doAcquired()
        doDiverts(s.divertCount)
        doBeginDeposit()
        if (s.verificationStatus == TransferVerificationStatusNames.VerificationRequired) {
          val _ = mustRight(
            sendView(testKit, ref, r => RecordDepositFaultCommand(transferId, 2L, "seed-dep-fault", r)),
            "seed-dep-fault"
          )
        } else {
          simulatePostCrashIfNeeded()
        }
      case DeliveryTransferStageNames.Delivered =>
        doPlan()
        doBeginAcquire()
        doAcquired()
        doDiverts(s.divertCount)
        doBeginDeposit()
        if (s.attemptEpoch == 2L) {
          val _ = mustRight(
            sendView(testKit, ref, r => RecordDepositConfirmedCommand(transferId, 2L, "rcpt-seed-01", r)),
            "seed-delivered-direct"
          )
        } else {
          val _ = mustRight(
            sendView(testKit, ref, r => RecordDepositFaultCommand(transferId, 2L, "seed-dep-fault", r)),
            "seed-delivered-fault"
          )
          val _ = mustRight(
            sendView(
              testKit,
              ref,
              r =>
                ResolveTransferVerificationCommand(
                  transferId,
                  SeedOpsActor,
                  TransferVerificationResolution.ConfirmedDelivered,
                  r
                )
            ),
            "seed-delivered-resolved"
          )
        }
      case DeliveryTransferStageNames.AbortedAtSource =>
        doPlan()
        if (s.attemptEpoch == 0L) {
          val _ = mustRight(
            sendView(testKit, ref, r => AbortPlannedTransferCommand(transferId, "seed-abort", r)),
            "seed-abort-planned"
          )
        } else if (s.attemptEpoch == 2L && s.divertCount == 0L) {
          doBeginAcquire()
          val _ = mustRight(
            sendView(testKit, ref, r => RecordAcquireFaultCommand(transferId, 1L, "seed-acq-fault", r)),
            "seed-abort-acq-fault"
          )
          val _ = mustRight(
            sendView(
              testKit,
              ref,
              r =>
                ResolveTransferVerificationCommand(
                  transferId,
                  SeedOpsActor,
                  TransferVerificationResolution.ConfirmedReturnedToSource,
                  r
                )
            ),
            "seed-abort-acq-resolved"
          )
        } else if (s.attemptEpoch == 2L) {
          doBeginAcquire()
          doAcquired()
          doDiverts(s.divertCount)
          val _ = mustRight(
            sendView(testKit, ref, r => RecordInTransitFaultCommand(transferId, 1L, "seed-transit-fault", r)),
            "seed-abort-tr-fault"
          )
          val _ = mustRight(
            sendView(
              testKit,
              ref,
              r =>
                ResolveTransferVerificationCommand(
                  transferId,
                  SeedOpsActor,
                  TransferVerificationResolution.ConfirmedReturnedToSource,
                  r
                )
            ),
            "seed-abort-tr-resolved"
          )
        } else {
          doBeginAcquire()
          doAcquired()
          doDiverts(s.divertCount)
          doBeginDeposit()
          val _ = mustRight(
            sendView(testKit, ref, r => RecordDepositFaultCommand(transferId, 2L, "seed-dep-fault", r)),
            "seed-abort-dep-fault"
          )
          val _ = mustRight(
            sendView(
              testKit,
              ref,
              r =>
                ResolveTransferVerificationCommand(
                  transferId,
                  SeedOpsActor,
                  TransferVerificationResolution.ConfirmedReturnedToSource,
                  r
                )
            ),
            "seed-abort-dep-resolved"
          )
        }
      case other =>
        throw new IllegalArgumentException(s"Unsupported seed custodyStage: $other")
    }

    SeededTransfer(transferId, ref, clockMs, settings, currentResId)
  }

  private def spawnActor(
      testKit: ActorTestKit,
      transferId: TransferId,
      settings: DeliveryTransferSettings,
      clockMs: AtomicLong,
      autoArmDriverOnRecovery: Boolean
  ): ActorRef[DeliveryTransferCommand] =
    testKit.spawn(
      DeliveryTransfer(
        transferId = transferId,
        settings = settings,
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false,
        autoArmDriverOnRecovery = autoArmDriverOnRecovery
      )
    )

  def executeAndClassify[O](
      testKit: ActorTestKit,
      seeded: SeededTransfer,
      build: ActorRef[Either[RejectCode, DeliveryTransferView]] => DeliveryTransferCommand,
      onRejected: String => O,
      onEmitted: String => O,
      onSucceededEmpty: O
  ): O = {
    val beforeCnt = persistedCount(testKit, seeded.transferId)
    val reply = sendView(testKit, seeded.ref, build)
    val delta = persistedDeltaNames(testKit, seeded.transferId, beforeCnt)
    reply match {
      case Left(err) =>
        assert(delta.isEmpty, s"Rejected command persisted unexpected events: $delta")
        onRejected(err.businessCode)
      case Right(_) =>
        delta match {
          case Vector() => onSucceededEmpty
          case Vector(evCls) => onEmitted(evCls)
          case many => throw new IllegalStateException(s"Expected <= 1 event, got $many")
        }
    }
  }
}

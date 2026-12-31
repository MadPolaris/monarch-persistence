package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand.SubmitEntryBatchCommand
import net.imadz.monarch.persistence.equipment._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import scala.concurrent.Future
import scala.concurrent.duration._

/** Pure unit tests for `W2b4-07b1` runtime settings, fail-closed validators, and `CoordinatorState` / `BatchStage` /
  * `TransferPhase` transitions (`R-21`, `R-26`, `R-41`).
  */
final class CustodyDeliveryStateSpec
    extends ScalaTestWithActorTestKit(ConfigFactory.parseString("akka.actor.allow-java-serialization = off"))
    with AnyWordSpecLike
    with Matchers {

  private val woId: WorkOrderId = WorkOrderId("wo-u-1")
  private val origId: OriginalLotId = OriginalLotId("orig-u-1")
  private val lotId: LotId = LotId("lot-u-1")
  private val nodeA: NodeId = NodeId("node-u-a")
  private val nodeB: NodeId = NodeId("node-u-b")
  private val areaA: AreaId = AreaId("area-u-a")
  private val areaB: AreaId = AreaId("area-u-b")
  private val eqA1: EquipmentId = EquipmentId("eq-u-a1")
  private val eqA2: EquipmentId = EquipmentId("eq-u-a2")
  private val poolOut: CustodyPoolId = CustodyPoolId("pool-u-out")
  private val poolShared: CustodyPoolId = CustodyPoolId("pool-u-shared")
  private val slot1: CustodySlotId = CustodySlotId("slot-1")
  private val slot2: CustodySlotId = CustodySlotId("slot-2")
  private val part1: CustodyPartitionId = CustodyPartitionId("part-1")

  private val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => fail(e.toString), identity)
  private val (signer, pubEntry) =
    JcaAsymmetricProof.generateEcdsaP256("cp-unit", "k1").fold(e => fail(e.toString), identity)
  private val verifier: KeyRingProofVerifier = new KeyRingProofVerifier("cp-unit", Vector(pubEntry))
  private val adminActor: ControlActorContext =
    ControlActorContext("op-admin", ControlPlaneRole.ControlAdmin, "unit-bootstrap")
  private val viewerActor: ControlActorContext =
    ControlActorContext("op-viewer", ControlPlaneRole.MonitorReadOnly, "unit-view")

  private val validToken: FencingToken = FencingToken(
    LotTokenScope(woId, lotId, None),
    TokenGenerations(1L, 0L, 0L, 0L),
    Instant.ofEpochMilli(1798703600000L),
    IssuerProof("cp-unit", "k1", "ECDSA-P256", "sig-unit-valid")
  )

  private val validTransferSettings: DeliveryTransferSettings =
    DeliveryTransferSettings.create(30.seconds, 30.seconds, 2L, 50, 2).fold(e => fail(e.toString), identity)

  private def batchInput(pbId: ProcessBatchId, items: Long = 10L, amt: Long = 1000L): WholeBatchInput[String] =
    WholeBatchInput("payload", BatchManifest(pbId, origId, lotId, items, amt, Vector.empty))

  private def batchCtx(
      pbId: ProcessBatchId,
      node: NodeId = nodeA,
      area: AreaId = areaA,
      items: Long = 10L,
      amt: Long = 1000L,
      bytes: Long = 128L
  ): ActiveBatchContext[WholeBatchInput[String]] =
    ActiveBatchContext(
      woId,
      origId,
      lotId,
      pbId,
      node,
      area,
      ExecutionTokenId("et-1"),
      batchInput(pbId, items, amt),
      bytes,
      GroupKey("g-1"),
      1L,
      Some(1798705000000L)
    )

  private def validBootstrapConfig: CustodyDeliveryBootstrapConfig[WholeBatchInput[String], String, String] = {
    val strCodec = new BoundedPayloadCodec[String](codecSettings) {
      override val codecTypeId: String = "unit.str"
      override val currentSchemaVersion: Int = 1
      override val minReadableSchemaVersion: Int = 1
      override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] = Right(
        value.getBytes(UTF_8)
      )
      override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
        Right(new String(bytes, UTF_8))
    }
    val inCodec = new BoundedPayloadCodec[WholeBatchInput[String]](codecSettings) {
      override val codecTypeId: String = "unit.in"
      override val currentSchemaVersion: Int = 1
      override val minReadableSchemaVersion: Int = 1
      override protected def encodePayload(value: WholeBatchInput[String]): Either[RejectCode, Array[Byte]] =
        Right(value.whole.getBytes(UTF_8))
      override protected def decodePayload(
          schemaVersion: Int,
          bytes: Array[Byte]
      ): Either[RejectCode, WholeBatchInput[String]] =
        Right(batchInput(ProcessBatchId("pb-d")))
    }
    val noopBeh = new EquipmentBehavior[WholeBatchInput[String], String] {
      override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
      override def prepare(input: WholeBatchInput[String]): Future[Either[RejectCode, Unit]] =
        Future.successful(Right(()))
      override def start(
          input: WholeBatchInput[String],
          report: Report
      ): Future[Either[RejectCode, Option[ExternalTicketRef]]] = Future.successful(Right(None))
      override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
      override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
      override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
      override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
      override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
      override def onRecoveryCompleted(
          ctx: RecoveryContext[WholeBatchInput[String]]
      ): Future[Either[RejectCode, Unit]] =
        Future.successful(Right(()))
    }
    val cls = new Classifier[String, WholeBatchInput[String], String] {
      override val attribution: JudgeAttribution =
        JudgeAttribution(JudgeId("u-j"), RuleVersion("v1"), ReasonCode("U_CLS"))
      override val declaredCategories: Set[OutcomeCategory] =
        Set(OutcomeCategory.Succeeded, OutcomeCategory.Failed, OutcomeCategory.Uncertain)
      override def classifyProgress(
          fb: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, ProgressAssessment] =
        Right(ProgressAssessment.Continue)
      override def classifyTerminal(
          fb: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, Vector[Outcome[String]]] =
        Right(
          Vector(
            GenericOutcome(OutcomeCategory.Succeeded, input.manifest.itemCount, input.manifest.totalAmountMinor, fb)
          )
        )
      override def onUncertain(reasonCode: String, input: WholeBatchInput[String]): Outcome[String] =
        GenericOutcome(OutcomeCategory.Uncertain, input.manifest.itemCount, input.manifest.totalAmountMinor, reasonCode)
    }
    val handleA = TypedNodeHandle[WholeBatchInput[String], String](nodeA, areaA, cls.declaredCategories, inCodec, true)
    val graph = StaticRouteGraph
      .compile[String](
        Vector(StaticRouteGraph.NodeSpec.fromHandle(handleA)),
        Vector(
          StaticRouteGraph
            .EdgeBinding(nodeA, OutcomeCategory.Succeeded, RouteTarget.TerminalExit(SettlementClass.Succeeded)),
          StaticRouteGraph.EdgeBinding(nodeA, OutcomeCategory.Failed, RouteTarget.TerminalExit(SettlementClass.Failed)),
          StaticRouteGraph
            .EdgeBinding(nodeA, OutcomeCategory.Uncertain, RouteTarget.TerminalExit(SettlementClass.Uncertain))
        )
      )
      .fold(e => fail(e.toString), identity)
    val reg = StepRouteRegistry
      .create(
        woId,
        nodeA,
        Map(nodeA -> RuntimeStepBinding(nodeA, areaA, noopBeh, cls, inCodec, strCodec, isDecisionPoint = true)),
        graph,
        defaultNeedsPostConditioning = false
      )
      .fold(e => fail(e.toString), identity)
    val cpSettings =
      ControlPlaneSettings
        .create(10.seconds, 30.seconds, 5.seconds, 60.seconds, 15.minutes, 60.minutes, 2, 100, 50, 2)
        .fold(e => fail(e.toString), identity)
    val cap = Capacity.create(100L, 4096L, 50L, 5).fold(e => fail(e.toString), identity)
    val mgrSettings =
      EquipmentManagerSettings
        .create(cap, GroupingPolicy.WithinWorkOrder(), 1, 2.seconds, 200.millis, 50, 2)
        .fold(e => fail(e.toString), identity)
    val hostSettings =
      EquipmentHostSettings
        .create(codecSettings, 5.minutes, 5.minutes, 50.millis, 1, None, 50, 2, requireCustodyReservation = true)
        .fold(e => fail(e.toString), identity)
    val poolSettings =
      CustodyPoolSettings.create(60.seconds, 15.minutes, 60.minutes, 50, 2).fold(e => fail(e.toString), identity)
    val delivSettings = CustodyDeliverySettings
      .create(5.seconds, 60.seconds, 60.seconds, GroupKey("grp"), 1L, validTransferSettings)
      .fold(e => fail(e.toString), identity)
    CustodyDeliveryBootstrapConfig(
      controlPlaneId = "cp-unit",
      tokenSigner = signer,
      proofVerifier = verifier,
      controlPlaneSettings = cpSettings,
      registry = reg,
      areas = Vector(AreaBootstrapSpec(areaA, nodeA, mgrSettings, hostSettings, Vector(eqA1))),
      pools = Vector(
        CustodyPoolBootstrapSpec(
          poolOut,
          CustodyZoneKind.AreaOutput,
          Some(areaA),
          4L,
          100L,
          Map(part1 -> CustodyPartitionCap(4L, 100L)),
          Vector(slot1, slot2),
          poolSettings
        ),
        CustodyPoolBootstrapSpec(
          poolShared,
          CustodyZoneKind.SharedStaging,
          None,
          4L,
          100L,
          Map(part1 -> CustodyPartitionCap(4L, 100L)),
          Vector(slot1),
          poolSettings
        )
      ),
      deliverySettings = delivSettings,
      bootstrapOperator = adminActor,
      terminalExitActor = Some(adminActor)
    )
  }

  "CustodyDeliverySettings" should {
    "enforce positive millisecond bounds, non-blank groupKey, and non-negative priorityTier" in {
      val ok = CustodyDeliverySettings
        .create(1.millis, 1.millis, 1.millis, GroupKey("  g-trim  "), 0L, validTransferSettings)
        .fold(e => fail(e.toString), identity)
      ok.defaultGroupKey shouldBe GroupKey("g-trim")
      ok.defaultPriorityTier shouldBe 0L

      CustodyDeliverySettings
        .create(0.millis, 1.millis, 1.millis, GroupKey("g"), 0L, validTransferSettings) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSettings}:askTimeout"))
      CustodyDeliverySettings
        .create(1.millis, 500.micros, 1.millis, GroupKey("g"), 0L, validTransferSettings) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSettings}:directTransportLeaseTtl"))
      CustodyDeliverySettings
        .create(1.millis, 1.millis, 0.millis, GroupKey("g"), 0L, validTransferSettings) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSettings}:poolReservationLeaseTtl"))
      CustodyDeliverySettings
        .create(1.millis, 1.millis, 1.millis, GroupKey("   "), 0L, validTransferSettings) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSettings}:defaultGroupKey"))
      CustodyDeliverySettings
        .create(1.millis, 1.millis, 1.millis, GroupKey("g"), -1L, validTransferSettings) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSettings}:defaultPriorityTier"))
    }
  }

  "CustodyDeliveryValidators" should {
    "reject every single-field perturbation of bootstrap config and accept valid lower boundaries (1L)" in {
      val base = validBootstrapConfig
      CustodyDeliveryValidators.validateBootstrapConfig(base) shouldBe Right(())

      val noAuditOp = ControlActorContext(" ", ControlPlaneRole.ControlAdmin, "unit-bootstrap")
      val noReasonOp = ControlActorContext("op-admin", ControlPlaneRole.ControlAdmin, " ")
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(controlPlaneId = " ")) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:controlPlaneId"))
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(bootstrapOperator = viewerActor)) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:bootstrapOperator"))
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(bootstrapOperator = noAuditOp)) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:bootstrapOperator"))
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(bootstrapOperator = noReasonOp)) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:bootstrapOperator"))
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(terminalExitActor = Some(viewerActor))) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:terminalExitActor"))
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(terminalExitActor = Some(noAuditOp))) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:terminalExitActor"))
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(terminalExitActor = None)) shouldBe Right(())

      val baseArea = base.areas.headOption.getOrElse(fail("area"))
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(areas = Vector.empty)) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:areas"))
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(areas = base.areas ++ base.areas)) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:duplicateArea"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(areas = Vector(baseArea.copy(areaId = areaB)), pools = Vector.empty)
      ) shouldBe
        Left(
          CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:missingRegistryArea")
        )
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(areas = Vector(baseArea, baseArea.copy(areaId = AreaId(" "), equipmentIds = Vector(eqA2))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:area: "))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(areas = Vector(baseArea.copy(equipmentIds = Vector.empty)))
      ) shouldBe
        Left(
          CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:area:${areaA.value}")
        )
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(areas = Vector(baseArea.copy(equipmentIds = Vector(EquipmentId(" ")))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:equipmentId"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(areas = Vector(baseArea.copy(equipmentIds = Vector(eqA1, eqA1))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:equipmentId"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(areas = Vector(baseArea, baseArea.copy(areaId = areaB, nodeId = nodeB, equipmentIds = Vector(eqA2))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.UnknownNode}:${nodeB.value}"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(areas = Vector(baseArea, baseArea.copy(areaId = areaB, nodeId = nodeA, equipmentIds = Vector(eqA2))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:areaMismatch"))

      val basePool = base.pools.headOption.getOrElse(fail("pool"))
      val sharedPool = base.pools(1)
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(pools = Vector(basePool, basePool))) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:duplicatePool"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(poolId = CustodyPoolId(s" ${areaA.value} "))))
      ) shouldBe
        Left(
          CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolAreaIdCollision")
        )
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(poolId = CustodyPoolId(" "))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:pool: "))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(slotIds = Vector.empty)))
      ) shouldBe
        Left(
          CoreRejectCodes.harmless(
            s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:pool:${poolOut.value}"
          )
        )
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(partitionCaps = Map.empty)))
      ) shouldBe
        Left(
          CoreRejectCodes.harmless(
            s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:pool:${poolOut.value}"
          )
        )
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(maxBatchSlots = 0L)))
      ) shouldBe
        Left(
          CoreRejectCodes.harmless(
            s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:pool:${poolOut.value}"
          )
        )
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(maxTotalItems = 0L)))
      ) shouldBe
        Left(
          CoreRejectCodes.harmless(
            s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:pool:${poolOut.value}"
          )
        )
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(slotIds = Vector(CustodySlotId(" ")))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolSlots"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(slotIds = Vector(slot1, slot1))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolSlots"))

      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(boundAreaId = None)))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolAreaBinding"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(boundAreaId = Some(AreaId(" ")))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolAreaBinding"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(boundAreaId = Some(areaB))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolAreaBinding"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(zoneKind = CustodyZoneKind.AreaStaging, boundAreaId = None)))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolAreaBinding"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(zoneKind = CustodyZoneKind.AreaStaging, boundAreaId = Some(areaB))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolAreaBinding"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(zoneKind = CustodyZoneKind.AreaStaging, boundAreaId = Some(areaA))))
      ) shouldBe Right(())
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool, sharedPool.copy(boundAreaId = Some(areaA))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolAreaBinding"))

      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools =
          Vector(basePool.copy(partitionCaps = Map(CustodyPartitionId(" ") -> CustodyPartitionCap(1L, 1L))))
        )
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolPartitions"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(partitionCaps = Map(part1 -> CustodyPartitionCap(0L, 10L)))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolPartitions"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(partitionCaps = Map(part1 -> CustodyPartitionCap(1L, 0L)))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolPartitions"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(partitionCaps = Map(part1 -> CustodyPartitionCap(5L, 100L)))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolPartitions"))
      CustodyDeliveryValidators.validateBootstrapConfig(
        base.copy(pools = Vector(basePool.copy(partitionCaps = Map(part1 -> CustodyPartitionCap(4L, 101L)))))
      ) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolPartitions"))
      val minBoundaryPool = basePool.copy(
        maxBatchSlots = 1L,
        maxTotalItems = 1L,
        slotIds = Vector(slot1),
        partitionCaps = Map(part1 -> CustodyPartitionCap(1L, 1L))
      )
      CustodyDeliveryValidators.validateBootstrapConfig(base.copy(pools = Vector(minBoundaryPool))) shouldBe Right(())
    }

    "validate SubmitEntryBatchCommand lower boundaries (1L/0L) and single-field identity/manifest perturbations" in {
      val pb1 = ProcessBatchId("pb-sub-1")
      val replyRef = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]().ref
      val validCmd = SubmitEntryBatchCommand[WholeBatchInput[String], String, String](
        woId,
        origId,
        lotId,
        nodeA,
        pb1,
        ExecutionTokenId("et-1"),
        batchInput(pb1, 1L, 0L),
        1L,
        Some(GroupKey("g-1")),
        Some(0L),
        Some(0L),
        validToken,
        replyRef
      )
      CustodyDeliveryValidators.validateSubmitBatch(validCmd) shouldBe Right(())
      CustodyDeliveryValidators.validateSubmitBatch(
        validCmd.copy(groupKey = None, priorityTier = None, deadlineMillis = None)
      ) shouldBe Right(())

      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(byteSize = 0L)) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSubmitBatch}:byteSize"))
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(priorityTier = Some(-1L))) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSubmitBatch}:priorityTier"))
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(groupKey = Some(GroupKey(" ")))) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSubmitBatch}:groupKey"))
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(deadlineMillis = Some(-1L))) shouldBe
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSubmitBatch}:deadlineMillis"))

      val idErr = Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSubmitBatch}:identity"))
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(workOrderId = WorkOrderId(" "))) shouldBe idErr
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(originalLotId = OriginalLotId(" "))) shouldBe idErr
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(lotId = LotId(" "))) shouldBe idErr
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(nodeId = NodeId(" "))) shouldBe idErr
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(processBatchId = ProcessBatchId(" "))) shouldBe idErr
      CustodyDeliveryValidators.validateSubmitBatch(
        validCmd.copy(executionTokenId = ExecutionTokenId(" "))
      ) shouldBe idErr

      val manErr = Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSubmitBatch}:manifest"))
      CustodyDeliveryValidators.validateSubmitBatch(
        validCmd.copy(input = batchInput(ProcessBatchId("other"), 1L, 0L))
      ) shouldBe manErr
      CustodyDeliveryValidators.validateSubmitBatch(
        validCmd.copy(
          input = WholeBatchInput("p", BatchManifest(pb1, origId, LotId("other-lot"), 1L, 0L, Vector.empty))
        )
      ) shouldBe manErr
      CustodyDeliveryValidators.validateSubmitBatch(
        validCmd.copy(
          input = WholeBatchInput("p", BatchManifest(pb1, OriginalLotId("other-orig"), lotId, 1L, 0L, Vector.empty))
        )
      ) shouldBe manErr
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(input = batchInput(pb1, 0L, 0L))) shouldBe manErr
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(input = batchInput(pb1, 1L, -1L))) shouldBe manErr

      val wrongScopeToken = FencingToken(
        LotTokenScope(woId, LotId("lot-other"), None),
        TokenGenerations(1L, 0L, 0L, 0L),
        Instant.ofEpochMilli(1798703600000L),
        IssuerProof("cp-unit", "k1", "ECDSA-P256", "sig-unit-other")
      )
      CustodyDeliveryValidators.validateSubmitBatch(validCmd.copy(token = wrongScopeToken)) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeLotMismatch))
    }
  }

  "CoordinatorState ADT transitions" should {
    "enforce BatchStage exclusivity, rollback only Submitting, bind OriginalLotId parity, and track pending redispatches" in {
      val s0 = CoordinatorState.empty[WholeBatchInput[String], String, String]
      val pb1 = ProcessBatchId("pb-s1")
      val ctx1 = batchCtx(pb1)

      val sReg = s0.withLotRegistered(lotId, validToken, Some(origId))
      sReg.boundOriginalLotFor(lotId) shouldBe Some(origId)
      sReg.hasOriginalLotBoundToOther(LotId("lot-other"), origId) shouldBe true
      sReg.hasOriginalLotBoundToOther(lotId, origId) shouldBe false

      val sSub = sReg.withEntrySubmitting(ctx1)
      sSub.toView.activeBatchCount shouldBe 1
      sSub.withEntryRolledBack(pb1).batches shouldBe Map.empty

      val sFin = sSub.withEntryFinalized(ctx1, validToken)
      sFin.tokenFor(lotId) shouldBe Some(validToken)
      sFin.withEntryRolledBack(pb1).batches.contains(pb1) shouldBe true

      val eab1 = EquipmentAreaBatchId("eab-s1")
      val sHost = sFin.withHostAssigned(areaA, eqA1, eab1, pb1)
      sHost.findBatchByHost(areaA, eqA1) shouldBe Some((pb1, eab1))
      val sMoved = sHost.withHostTransferred(areaA, eqA2, eab1)
      sMoved.findBatchByHost(areaA, eqA2) shouldBe Some((pb1, eab1))
      sMoved.withHostBatchCleared(eab1).findBatchByHost(areaA, eqA2) shouldBe None

      val sHold = sHost.withPrepareVerificationHold(areaA, eqA1, eab1)
      sHold.findBatchByHost(areaA, eqA1) shouldBe Some((pb1, eab1))
      sHold.batches.get(pb1).map(_.stage) shouldBe Some(
        BatchStage.VerificationHold(areaA, eqA1, eab1, 0L, None)
      )
      val fb1 = FeedbackId("fb-latch-1")
      val sOutbox = s0.copy(outbox = Map(fb1 -> OutboxFlight((areaA, eqA1), pb1, inFlight = true)))
      sOutbox.hasActiveOutboxForBatch(pb1) shouldBe true
      sOutbox.hasActiveOutboxForBatch(ProcessBatchId("pb-other")) shouldBe false
      sOutbox.withOutboxReleased(fb1).outbox.get(fb1) shouldBe Some(
        OutboxFlight((areaA, eqA1), pb1, inFlight = false)
      )

      val xferStopId = TransferId("xfer-stopping-1")
      val sStopping = s0.copy(stoppingTransfers = Set(xferStopId))
      sStopping.toView.activeTransferCount shouldBe 1
      sStopping.toView.activeTransferIds shouldBe Vector(xferStopId)

      val pr1 = PendingAreaRedispatch(eab1, eqA1)
      val sQueued = sHost.enqueuePendingRedispatch(areaA, pr1).enqueuePendingRedispatch(areaA, pr1)
      sQueued.hasPendingRedispatch(areaA) shouldBe true
      sQueued.pendingRedispatches.get(areaA) shouldBe Some(Vector(pr1))
      val (popped, sPopped) = sQueued.popPendingRedispatch(areaA).getOrElse(fail("Expected pending redispatch"))
      popped shouldBe pr1
      sPopped.hasPendingRedispatch(areaA) shouldBe false
      val sPrep = sPopped.prependPendingRedispatch(areaA, pr1)
      sPrep.pendingRedispatches.get(areaA) shouldBe Some(Vector(pr1))
      val sClearedRd = sPrep.withHostBatchCleared(eab1)
      sClearedRd.hasPendingRedispatch(areaA) shouldBe false
    }
  }

  "CustodyDeliveryCoordinator public token cache & Protobuf bootstrap preflight" should {
    "handle UpdateLotTokenCacheCommand happy path and fail-closed reject branches" in {
      val settings = CustodyDeliverySettings
        .create(2.seconds, 30.seconds, 30.seconds, GroupKey("g-tok"), 1L, validTransferSettings)
        .fold(e => fail(e.toString), identity)
      val coordRef = testKit.spawn(
        CustodyDeliveryCoordinator[WholeBatchInput[String], String, String](
          settings = settings,
          observers = CustodyDeliveryObservers.NoOp,
          clock = () => Instant.ofEpochMilli(1798700000000L)
        )
      )
      val viewP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()

      // 1. TopologyNotBound before BindTopologyCommand
      coordRef ! CustodyDeliveryCommand.UpdateLotTokenCacheCommand(lotId, validToken, viewP.ref)
      viewP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.TopologyNotBound))

      // Bind topology with empty lots
      val cfg = validBootstrapConfig
      val topo = CoordinatorTopology[WholeBatchInput[String], String, String](
        registry = cfg.registry,
        controlPlane = testKit.createTestProbe[ControlPlaneCommand]().ref,
        workOrders = Map.empty,
        lots = Map.empty,
        areaManagers = Map.empty,
        hostsByArea = Map.empty,
        hosts = Map.empty,
        pools = Map.empty,
        terminalExitActor = None
      )
      coordRef ! CustodyDeliveryCommand.BindTopologyCommand(topo, viewP.ref)
      viewP.receiveMessage().fold(e => fail(e.toString), _.topologyBound) shouldBe true

      // 2. UnknownLot before RegisterLotCommand
      coordRef ! CustodyDeliveryCommand.UpdateLotTokenCacheCommand(lotId, validToken, viewP.ref)
      viewP.receiveMessage() shouldBe Left(
        CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownLot}:${lotId.value}")
      )

      // Register lot
      val lotRef = testKit.createTestProbe[net.imadz.monarch.persistence.lot.LotCommand]().ref
      coordRef ! CustodyDeliveryCommand.RegisterLotCommand(lotId, lotRef, validToken, viewP.ref, Some(origId))
      viewP.receiveMessage().fold(e => fail(e.toString), _.topologyBound) shouldBe true

      // 3. Token scope mismatch rejected fail-closed
      val wrongLotToken = validToken.copy(scope = LotTokenScope(woId, LotId("lot-other-scope"), None))
      coordRef ! CustodyDeliveryCommand.UpdateLotTokenCacheCommand(lotId, wrongLotToken, viewP.ref)
      viewP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeLotMismatch))

      // 4. Valid rotated token accepted
      val rotatedToken = validToken.copy(generations = TokenGenerations(2L, 0L, 0L, 0L))
      coordRef ! CustodyDeliveryCommand.UpdateLotTokenCacheCommand(lotId, rotatedToken, viewP.ref)
      viewP.receiveMessage() shouldBe Right(
        CoordinatorView(
          topologyBound = true,
          activeBatchCount = 0,
          stagedEntryCount = 0,
          activeTransferCount = 0,
          stagedBatchIds = Vector.empty,
          activeTransferIds = Vector.empty
        )
      )
    }

    "reject CustodyDeliveryBootstrap.validateAllProtobufBindings on an ActorSystem missing Protobuf bindings" in {
      val emptySystem = akka.actor.typed.ActorSystem(
        akka.actor.typed.scaladsl.Behaviors.empty[String],
        "unbound-protobuf-check",
        ConfigFactory.parseString(
          """akka.actor.allow-java-serialization = off
            |akka.actor.serialization-bindings {
            |  "net.imadz.monarch.persistence.controlplane.ControlPlaneEvent" = none
            |  "net.imadz.monarch.persistence.controlplane.ControlPlaneState" = none
            |}""".stripMargin
        )
      )
      try {
        CustodyDeliveryBootstrap.validateAllProtobufBindings(emptySystem) shouldBe Left(
          CoreRejectCodes.harmless(
            s"${ControlPlaneRejectCodes.SerializationBindingMissing}:ControlPlaneEvent:unbound,ControlPlaneState:akka.serialization.DisabledJavaSerializer"
          )
        )
      } finally {
        emptySystem.terminate()
      }
    }
  }
}

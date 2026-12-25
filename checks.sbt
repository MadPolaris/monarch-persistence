// Aligned with metarch-truthsrc/saga-sample/generated-scaffold/checks.sbt (scala-cqrs-play-service:2)
// Managed 5-Layer Static Quality Gate (Compiler + WartRemover + Scapegoat + Scalafix).
ThisBuild / semanticdbEnabled := true
ThisBuild / semanticdbVersion := scalafixSemanticdb.revision
ThisBuild / scapegoatVersion := "3.1.2"

Compile / scalacOptions ++= Seq(
  "-Xlint:unused",
  "-Wconf:src=src_managed/.*:s",
)

// Layer 2 (WartRemover): hard errors on partial/unsafe constructs.
// Note: build.sbt enables -Werror, which promotes WartRemover's legacy reporter.warning() calls to fatal errors;
// therefore wartremoverWarnings (Null/Throw/AsInstanceOf/IsInstanceOf) are enforced via Scalafix DisableSyntax instead.
Compile / compile / wartremoverErrors ++= Seq(
  Wart.Return,
  Wart.Var,
  Wart.OptionPartial,
  Wart.TryPartial,
  Wart.EitherProjectionPartial,
  Wart.While,
  Wart.MutableDataStructures,
  Wart.Any,
)

// Brownfield baseline: 18 pre-existing files with Wart.Var / Wart.OptionPartial / Wart.Return debt (112 hits).
// All other 48 existing files and ALL new files are strictly enforced.
wartremoverExcluded ++= Seq(
  (Compile / sourceManaged).value,
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "ManagedRunScope.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "PersistentMonarch.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "ProtocolLimits.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "batch" / "BatchCoordinator.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "batch" / "BatchProgress.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "controlplane" / "ControlPlaneActor.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "delivery" / "DeliveryState.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "delivery" / "DeliveryValidation.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "delivery" / "PersistentInbox.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "equipment" / "EquipmentHost.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "equipment" / "EquipmentManager.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "lot" / "LotEntity.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "operation" / "OperationState.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "operation" / "PersistentOperation.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "resource" / "ResourceCoordinator.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "resource" / "ResourceState.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "workflow" / "BatchModel.scala",
  (Compile / scalaSource).value / "net" / "imadz" / "monarch" / "persistence" / "workorder" / "WorkOrderEntity.scala",
)

// Brownfield baseline: 49 pre-existing files with Scapegoat debt (284 hits).
// All other 17 existing files and ALL new files are strictly checked by Scapegoat (123 inspections).
scapegoatIgnoredFiles := Seq(
  ".*/src_managed/.*",
  ".*/net/imadz/monarch/persistence/ManagedRunScope\\.scala",
  ".*/net/imadz/monarch/persistence/MonarchProtoConverters\\.scala",
  ".*/net/imadz/monarch/persistence/MonarchSerializer\\.scala",
  ".*/net/imadz/monarch/persistence/PersistentMonarch\\.scala",
  ".*/net/imadz/monarch/persistence/PersistentMonarchSettings\\.scala",
  ".*/net/imadz/monarch/persistence/ProtocolLimits\\.scala",
  ".*/net/imadz/monarch/persistence/RunProtocolSerializer\\.scala",
  ".*/net/imadz/monarch/persistence/RunSubmission\\.scala",
  ".*/net/imadz/monarch/persistence/batch/BatchCodec\\.scala",
  ".*/net/imadz/monarch/persistence/batch/BatchCoordinator\\.scala",
  ".*/net/imadz/monarch/persistence/batch/BatchProgress\\.scala",
  ".*/net/imadz/monarch/persistence/batch/BatchProtocol\\.scala",
  ".*/net/imadz/monarch/persistence/batch/BatchSerializer\\.scala",
  ".*/net/imadz/monarch/persistence/batch/ShardedWorkflowHost\\.scala",
  ".*/net/imadz/monarch/persistence/batch/WorkflowHost\\.scala",
  ".*/net/imadz/monarch/persistence/controlplane/ControlPlaneActor\\.scala",
  ".*/net/imadz/monarch/persistence/controlplane/ControlPlaneSerializer\\.scala",
  ".*/net/imadz/monarch/persistence/controlplane/ControlPlaneState\\.scala",
  ".*/net/imadz/monarch/persistence/delivery/DeliveryClient\\.scala",
  ".*/net/imadz/monarch/persistence/delivery/DeliveryProtoConverters\\.scala",
  ".*/net/imadz/monarch/persistence/delivery/DeliverySerializer\\.scala",
  ".*/net/imadz/monarch/persistence/delivery/DeliverySettings\\.scala",
  ".*/net/imadz/monarch/persistence/delivery/DeliveryState\\.scala",
  ".*/net/imadz/monarch/persistence/delivery/DeliveryValidation\\.scala",
  ".*/net/imadz/monarch/persistence/delivery/PersistentInbox\\.scala",
  ".*/net/imadz/monarch/persistence/equipment/EquipmentHost\\.scala",
  ".*/net/imadz/monarch/persistence/equipment/EquipmentHostSerializer\\.scala",
  ".*/net/imadz/monarch/persistence/equipment/EquipmentManager\\.scala",
  ".*/net/imadz/monarch/persistence/equipment/EquipmentManagerSerializer\\.scala",
  ".*/net/imadz/monarch/persistence/lot/LotEntity\\.scala",
  ".*/net/imadz/monarch/persistence/lot/LotSerializer\\.scala",
  ".*/net/imadz/monarch/persistence/lot/LotState\\.scala",
  ".*/net/imadz/monarch/persistence/operation/OperationProtoConverters\\.scala",
  ".*/net/imadz/monarch/persistence/operation/OperationSerializer\\.scala",
  ".*/net/imadz/monarch/persistence/operation/OperationSettings\\.scala",
  ".*/net/imadz/monarch/persistence/operation/OperationState\\.scala",
  ".*/net/imadz/monarch/persistence/operation/OperationValidation\\.scala",
  ".*/net/imadz/monarch/persistence/operation/PersistentOperation\\.scala",
  ".*/net/imadz/monarch/persistence/resource/ResourceAdmissionPort\\.scala",
  ".*/net/imadz/monarch/persistence/resource/ResourceCoordinator\\.scala",
  ".*/net/imadz/monarch/persistence/resource/ResourceProtoConverters\\.scala",
  ".*/net/imadz/monarch/persistence/resource/ResourceSerializer\\.scala",
  ".*/net/imadz/monarch/persistence/resource/ResourceSettings\\.scala",
  ".*/net/imadz/monarch/persistence/resource/ResourceState\\.scala",
  ".*/net/imadz/monarch/persistence/resource/ResourceValidation\\.scala",
  ".*/net/imadz/monarch/persistence/workflow/BatchModel\\.scala",
  ".*/net/imadz/monarch/persistence/workorder/WorkOrderEntity\\.scala",
  ".*/net/imadz/monarch/persistence/workorder/WorkOrderSerializer\\.scala",
  ".*/net/imadz/monarch/persistence/workorder/WorkOrderState\\.scala",
)

// Brownfield baseline: 41 pre-existing files with Scalafix DisableSyntax debt (274 hits).
// All other 25 existing files and ALL new files are strictly checked by Scalafix.
Compile / scalafix / unmanagedSources := {
  val brownfield = Set(
    "BatchCodec.scala",
    "BatchCoordinator.scala",
    "BatchModel.scala",
    "BatchSerializer.scala",
    "ControlPlaneActor.scala",
    "ControlPlaneSerializer.scala",
    "DeliveryClient.scala",
    "DeliveryProtoConverters.scala",
    "DeliverySerializer.scala",
    "DeliverySettings.scala",
    "DeliveryValidation.scala",
    "EquipmentHost.scala",
    "EquipmentHostSerializer.scala",
    "EquipmentHostState.scala",
    "EquipmentManager.scala",
    "EquipmentManagerSerializer.scala",
    "LotEntity.scala",
    "LotSerializer.scala",
    "ManagedRunScope.scala",
    "MonarchProtoConverters.scala",
    "MonarchSerializer.scala",
    "OperationProtoConverters.scala",
    "OperationSerializer.scala",
    "OperationSettings.scala",
    "OperationValidation.scala",
    "PersistentInbox.scala",
    "PersistentMonarch.scala",
    "PersistentOperation.scala",
    "ProtocolLimits.scala",
    "ResourceAdmissionPort.scala",
    "ResourceCoordinator.scala",
    "ResourceProtoConverters.scala",
    "ResourceSerializer.scala",
    "ResourceSettings.scala",
    "ResourceValidation.scala",
    "RunProtocolSerializer.scala",
    "ShardedWorkflowHost.scala",
    "WorkOrderEntity.scala",
    "WorkOrderSerializer.scala",
    "WorkflowHost.scala",
  )
  (Compile / unmanagedSources).value.filterNot(f => brownfield.contains(f.getName))
}

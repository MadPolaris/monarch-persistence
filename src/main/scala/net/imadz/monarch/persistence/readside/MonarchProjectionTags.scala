package net.imadz.monarch.persistence.readside

/** Single-source Akka Persistence JDBC tag & persistence-id prefixes shared by write-side `EventSourcedBehavior`s and
  * `MonarchJdbcProjection` (`R-23`).
  */
object MonarchProjectionTags {
  val ReadSide: String = "monarch-readside"

  val WorkOrderPrefix: String = "monarch-work-order|"
  val LotPrefix: String = "monarch-lot|"
  val EquipmentManagerPrefix: String = "monarch-equipment-manager|"
  val EquipmentHostPrefix: String = "monarch-equipment-host|"
  val ControlPlanePrefix: String = "monarch-control-plane|"
  val CustodyPoolPrefix: String = "monarch-custody-pool|"
  val DeliveryTransferPrefix: String = "monarch-delivery-transfer|"
  val CustodyReBatchPrefix: String = "monarch-custody-rebatch|"
}

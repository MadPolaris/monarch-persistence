package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs._
import play.api.libs.json._

import scala.util.Try

/** Fail-closed `play-json` macro-derived HTTP & SSE boundary codecs (`R-21`).
  *   - Strictly uses `Json.format[T]` / `Json.writes[T]` (inner-to-outer declaration order).
  *   - Strictly typed JSON codecs isolated inside this boundary module.
  */
@SuppressWarnings(Array("org.wartremover.warts.Any"))
object ReadSideApiJsonCodecs {

  private val InvalidJsonErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidPayloadJson)

  implicit val apiErrorResponseFormat: OFormat[ApiErrorResponse] = Json.format[ApiErrorResponse]
  implicit val monitorHealthResponseFormat: OFormat[MonitorHealthResponse] = Json.format[MonitorHealthResponse]
  implicit val monitorSnapshotResponseFormat: OFormat[MonitorSnapshotResponse] = Json.format[MonitorSnapshotResponse]
  implicit val workOrderDetailResponseFormat: OFormat[WorkOrderDetailResponse] = Json.format[WorkOrderDetailResponse]
  implicit val lotDetailResponseFormat: OFormat[LotDetailResponse] = Json.format[LotDetailResponse]
  implicit val lotBranchesResponseFormat: OFormat[LotBranchesResponse] = Json.format[LotBranchesResponse]
  implicit val areaDetailResponseFormat: OFormat[AreaDetailResponse] = Json.format[AreaDetailResponse]
  implicit val controlPlaneDetailResponseFormat: OFormat[ControlPlaneDetailResponse] =
    Json.format[ControlPlaneDetailResponse]
  implicit val timelineQueryResponseFormat: OFormat[TimelineQueryResponse] = Json.format[TimelineQueryResponse]
  implicit val violationsQueryResponseFormat: OFormat[ViolationsQueryResponse] = Json.format[ViolationsQueryResponse]
  implicit val equipmentProgressResponseFormat: OFormat[EquipmentProgressResponse] =
    Json.format[EquipmentProgressResponse]
  implicit val sseSnapshotRequiredPayloadFormat: OFormat[SseSnapshotRequiredPayload] =
    Json.format[SseSnapshotRequiredPayload]
  implicit val sseHeartbeatPayloadFormat: OFormat[SseHeartbeatPayload] = Json.format[SseHeartbeatPayload]
  implicit val custodyPoolsResponseFormat: OFormat[CustodyPoolsQueryResponse] = custodyPoolsQueryResponseFormat
  implicit val deliveryTransfersResponseFormat: OFormat[DeliveryTransfersQueryResponse] =
    deliveryTransfersQueryResponseFormat

  implicit val sseViewRowWrites: Writes[SseViewRow] = Writes {
    case SseViewRow.WorkOrderRow(v) => Json.toJson(v)
    case SseViewRow.LotRow(v) => Json.toJson(v)
    case SseViewRow.ControlPlaneRow(v) => Json.toJson(v)
    case SseViewRow.EquipmentAreaRow(v) => Json.toJson(v)
    case SseViewRow.TimelineRow(v) => Json.toJson(v)
    case SseViewRow.ViolationRow(v) => Json.toJson(v)
    case SseViewRow.SplitMergeEdgeRow(v) => Json.toJson(v)
    case SseViewRow.BranchRow(v) => Json.toJson(v)
    case SseViewRow.CustodyPoolRow(v) => Json.toJson(v)
    case SseViewRow.DeliveryTransferRow(v) => Json.toJson(v)
    case SseViewRow.CustodyReBatchRow(v) => Json.toJson(v)
    case SseViewRow.DeletedRow(_) => JsNull
  }

  implicit val ssePatchEnvelopeWrites: OWrites[SsePatchEnvelope] = Json.writes[SsePatchEnvelope]

  def encode[A](value: A)(implicit writes: Writes[A]): String =
    Json.stringify(Json.toJson(value))

  def decode[A](raw: String)(implicit reads: Reads[A]): Either[RejectCode, A] =
    Try(Json.parse(raw)).toEither.left
      .map(_ => InvalidJsonErr)
      .flatMap { js =>
        js.validate[A] match {
          case JsSuccess(value, _) => Right(value)
          case JsError(_) => Left(InvalidJsonErr)
        }
      }
}

package net.imadz.monarch.persistence.controlplane

import net.imadz.monarch.domain._
import play.api.libs.json._

import scala.concurrent.duration._
import scala.util.Try

/** Strongly typed HTTP request/response DTOs and `play-json` boundary codecs for `ControlPlaneHttpRoutes` (`R-21`). */
private[controlplane] object ControlPlaneHttpJsonCodecs {

  private val KindByName: Map[String, LifecycleCommandKind] =
    LifecycleCommandKind.all.map(k => k.name -> k).toMap

  // --- Typed Request DTOs ---

  final case class IssueTokenRequest(
      scope: TokenScope,
      expiresAtMillis: Long,
      reason: Option[String]
  )

  final case class InitiateRotationRequest(
      scope: RotationScope,
      expectedAreas: Set[AreaId],
      jumpTo: Option[Long],
      reason: Option[String]
  )

  final case class SupersedeRotationRequest(
      scope: RotationScope,
      expectedAreas: Set[AreaId],
      jumpTo: Long,
      reason: Option[String]
  )

  final case class UnlockWithExclusionsRequest(
      areasToExclude: Set[AreaId],
      fence: BarrierFenceConfirmation,
      reason: Option[String]
  )

  final case class UpsertBreakpointPolicyRequest(
      ruleId: BreakpointRuleId,
      scope: BreakpointScopeRequest,
      attribution: JudgeAttribution,
      reason: Option[String]
  )

  final case class ReasonOnlyRequest(reason: Option[String])

  final case class EquipmentActionRequest(
      reason: Option[String],
      resolution: Option[String]
  )

  final case class LotBreakpointReleaseRequest(
      workOrderId: WorkOrderId,
      holdId: HoldId,
      reason: Option[String]
  )

  final case class LotBreakpointDispositionRequest(
      workOrderId: WorkOrderId,
      holdId: HoldId,
      disposition: String,
      reason: Option[String]
  )

  // --- Typed Response DTOs ---

  final case class HealthResponse(status: String, controlPlaneId: String)
  final case class ErrorResponse(error: String, message: String)
  final case class BreakpointWaitsResponse(
      controlPlaneId: String,
      neverAutoRelease: Boolean,
      items: Vector[BreakpointWaitEntryView]
  )
  final case class TokenAuditsResponse(controlPlaneId: String, audits: Vector[TokenAuditRecord])
  final case class IssuedTokenResponse(
      tokenFingerprintSha256: String,
      issuerId: String,
      keyId: String,
      expiresAtMillis: Long,
      generations: TokenGenerations
  )
  final case class RotationInitiatedResponse(
      scope: String,
      newGeneration: Long,
      issuerId: String,
      keyId: String
  )
  final case class RotationSupersededResponse(scope: String, newGeneration: Long)
  final case class UnlockExclusionResponse(targetGeneration: Long, newlyExcludedAreas: Vector[String])
  final case class UpsertPolicyResponse(ruleCount: Int, ruleIds: Vector[String])
  final case class RemovePolicyResponse(ruleCount: Int, removedRuleId: String)

  // --- Boundary decode/encode helpers ---

  def decodeRequest[A](body: String)(implicit reads: Reads[A]): Either[RejectCode, A] =
    Try(Json.parse(body)).toEither.left
      .map(_ => CoreRejectCodes.harmless(CoreRejectCodes.InvalidState))
      .flatMap { js =>
        js.validate[A] match {
          case JsSuccess(value, _) => Right(value)
          case JsError(_) => Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState))
        }
      }

  def encodeResponse[A](value: A)(implicit writes: Writes[A]): String =
    Json.stringify(Json.toJson(value))

  def scopeLabel(scope: RotationScope): String = scope match {
    case RotationScope.SystemScope => "SystemScope"
    case RotationScope.WorkOrderScope(wo) => s"WorkOrderScope:${wo.value}"
    case RotationScope.LotScope(wo, lot) => s"LotScope:${wo.value}:${lot.value}"
    case RotationScope.AreaScope(area) => s"AreaScope:${area.value}"
  }

  // --- Strict fail-closed field readers ---

  private def reqNonEmpty(obj: JsObject, field: String): JsResult[String] =
    (obj \ field).toOption match {
      case Some(JsString(raw)) if raw.trim.nonEmpty => JsSuccess(raw.trim)
      case _ => JsError(JsPath \ field, "non-empty string required")
    }

  private def optText(obj: JsObject, field: String): Option[String] =
    (obj \ field).toOption.collect { case JsString(raw) => raw }

  private def optNonEmpty(obj: JsObject, field: String): Option[String] =
    optText(obj, field).map(_.trim).filter(_.nonEmpty)

  private def reqIntegralLong(obj: JsObject, field: String): JsResult[Long] =
    (obj \ field).toOption match {
      case Some(JsNumber(bd)) if bd.isValidLong => JsSuccess(bd.toLong)
      case _ => JsError(JsPath \ field, "integral long required")
    }

  private def optIntegralLong(obj: JsObject, field: String): Option[Long] =
    (obj \ field).toOption.collect { case JsNumber(bd) if bd.isValidLong => bd.toLong }

  private def stringSetField(obj: JsObject, field: String): Set[String] =
    (obj \ field).toOption match {
      case Some(JsArray(elems)) =>
        elems.collect { case JsString(raw) if raw.trim.nonEmpty => raw.trim }.toSet
      case _ => Set.empty
    }

  private def parseLifecycleActions(names: Set[String]): JsResult[Set[LifecycleCommandKind]] = {
    val pairs = names.toVector.map(n => n -> KindByName.get(n))
    pairs.collectFirst { case (bad, None) => bad } match {
      case Some(bad) => JsError(JsPath \ "allowedActions", s"unknown lifecycle action: $bad")
      case None => JsSuccess(pairs.collect { case (_, Some(k)) => k }.toSet)
    }
  }

  // --- Implicit Reads ---

  implicit val tokenScopeReads: Reads[TokenScope] = Reads {
    case obj: JsObject =>
      optNonEmpty(obj, "scopeKind") match {
        case Some("LotTokenScope") =>
          for {
            wo <- reqNonEmpty(obj, "workOrderId")
            lot <- reqNonEmpty(obj, "lotId")
            area = optNonEmpty(obj, "areaId").map(AreaId.apply)
          } yield LotTokenScope(WorkOrderId(wo), LotId(lot), area)
        case Some("AreaOpsTokenScope") =>
          for {
            area <- reqNonEmpty(obj, "areaId")
            purpose <- reqNonEmpty(obj, "purpose")
            maxTtlMs <- reqIntegralLong(obj, "maxTtlMillis")
            actions <- parseLifecycleActions(stringSetField(obj, "allowedActions"))
            scope <- AreaOpsTokenScope.create(AreaId(area), purpose, actions, maxTtlMs.millis) match {
              case Right(s) => JsSuccess(s)
              case Left(err) => JsError(err.businessCode)
            }
          } yield scope
        case _ =>
          JsError(JsPath \ "scopeKind", "invalid token scopeKind")
      }
    case _ => JsError("object expected")
  }

  implicit val rotationScopeReads: Reads[RotationScope] = Reads {
    case obj: JsObject =>
      optNonEmpty(obj, "scopeKind") match {
        case Some("SystemScope") => JsSuccess(RotationScope.SystemScope)
        case Some("WorkOrderScope") =>
          reqNonEmpty(obj, "workOrderId").map(id => RotationScope.WorkOrderScope(WorkOrderId(id)))
        case Some("LotScope") =>
          for {
            wo <- reqNonEmpty(obj, "workOrderId")
            lot <- reqNonEmpty(obj, "lotId")
          } yield RotationScope.LotScope(WorkOrderId(wo), LotId(lot))
        case Some("AreaScope") =>
          reqNonEmpty(obj, "areaId").map(id => RotationScope.AreaScope(AreaId(id)))
        case _ =>
          JsError(JsPath \ "scopeKind", "invalid rotation scopeKind")
      }
    case _ => JsError("object expected")
  }

  implicit val fenceConfirmationReads: Reads[BarrierFenceConfirmation] = Reads {
    case obj: JsObject =>
      for {
        kind <- reqNonEmpty(obj, "fenceKind")
        ref <- reqNonEmpty(obj, "evidenceRef")
        fence <- kind match {
          case "PhysicalIsolation" => JsSuccess(BarrierFenceConfirmation.PhysicalIsolation(ref))
          case "OldTokensExpired" => JsSuccess(BarrierFenceConfirmation.OldTokensExpired(ref))
          case "ConfirmedNoInFlightAcceptedRisk" =>
            JsSuccess(BarrierFenceConfirmation.ConfirmedNoInFlightAcceptedRisk(ref))
          case _ => JsError(JsPath \ "fenceKind", "invalid fenceKind")
        }
      } yield fence
    case _ => JsError("object expected")
  }

  implicit val breakpointScopeRequestReads: Reads[BreakpointScopeRequest] = Reads {
    case obj: JsObject =>
      optNonEmpty(obj, "scopeKind") match {
        case Some("GlobalSingleStep") => JsSuccess(BreakpointScopeRequest.GlobalSingleStepForbidden)
        case Some("LotNodes") =>
          reqNonEmpty(obj, "workOrderId").map { wo =>
            BreakpointScopeRequest.LotNodes(
              workOrderId = WorkOrderId(wo),
              lotIds = stringSetField(obj, "lotIds").map(LotId.apply),
              targetNodes = stringSetField(obj, "targetNodes").map(NodeId.apply)
            )
          }
        case _ => JsError(JsPath \ "scopeKind", "invalid breakpoint scopeKind")
      }
    case _ => JsError("object expected")
  }

  implicit val issueTokenRequestReads: Reads[IssueTokenRequest] = Reads {
    case obj: JsObject =>
      for {
        scope <- tokenScopeReads.reads(obj)
        expMs <- reqIntegralLong(obj, "expiresAtMillis")
      } yield IssueTokenRequest(scope, expMs, optText(obj, "reason"))
    case _ => JsError("object expected")
  }

  implicit val initiateRotationRequestReads: Reads[InitiateRotationRequest] = Reads {
    case obj: JsObject =>
      rotationScopeReads.reads(obj).map { scope =>
        InitiateRotationRequest(
          scope = scope,
          expectedAreas = stringSetField(obj, "expectedAreas").map(AreaId.apply),
          jumpTo = optIntegralLong(obj, "jumpTo"),
          reason = optText(obj, "reason")
        )
      }
    case _ => JsError("object expected")
  }

  implicit val supersedeRotationRequestReads: Reads[SupersedeRotationRequest] = Reads {
    case obj: JsObject =>
      for {
        scope <- rotationScopeReads.reads(obj)
        jumpTo <- reqIntegralLong(obj, "jumpTo")
      } yield SupersedeRotationRequest(
        scope = scope,
        expectedAreas = stringSetField(obj, "expectedAreas").map(AreaId.apply),
        jumpTo = jumpTo,
        reason = optText(obj, "reason")
      )
    case _ => JsError("object expected")
  }

  implicit val unlockWithExclusionsRequestReads: Reads[UnlockWithExclusionsRequest] = Reads {
    case obj: JsObject =>
      fenceConfirmationReads.reads(obj).map { fence =>
        UnlockWithExclusionsRequest(
          areasToExclude = stringSetField(obj, "areasToExclude").map(AreaId.apply),
          fence = fence,
          reason = optText(obj, "reason")
        )
      }
    case _ => JsError("object expected")
  }

  implicit val upsertBreakpointPolicyRequestReads: Reads[UpsertBreakpointPolicyRequest] = Reads {
    case obj: JsObject =>
      for {
        ruleId <- reqNonEmpty(obj, "ruleId")
        scope <- breakpointScopeRequestReads.reads(obj)
        judgeId <- reqNonEmpty(obj, "judgeId")
        ruleVer <- reqNonEmpty(obj, "ruleVersion")
      } yield UpsertBreakpointPolicyRequest(
        ruleId = BreakpointRuleId(ruleId),
        scope = scope,
        attribution = JudgeAttribution(JudgeId(judgeId), RuleVersion(ruleVer), ReasonCode.Breakpoint),
        reason = optText(obj, "reason")
      )
    case _ => JsError("object expected")
  }

  implicit val reasonOnlyRequestReads: Reads[ReasonOnlyRequest] = Reads {
    case obj: JsObject => JsSuccess(ReasonOnlyRequest(optText(obj, "reason")))
    case _ => JsError("object expected")
  }

  implicit val equipmentActionRequestReads: Reads[EquipmentActionRequest] = Reads {
    case obj: JsObject => JsSuccess(EquipmentActionRequest(optText(obj, "reason"), optText(obj, "resolution")))
    case _ => JsError("object expected")
  }

  implicit val lotBreakpointReleaseRequestReads: Reads[LotBreakpointReleaseRequest] = Reads {
    case obj: JsObject =>
      for {
        woId <- reqNonEmpty(obj, "workOrderId")
        holdId <- reqNonEmpty(obj, "holdId")
      } yield LotBreakpointReleaseRequest(WorkOrderId(woId), HoldId(holdId), optText(obj, "reason"))
    case _ => JsError("object expected")
  }

  implicit val lotBreakpointDispositionRequestReads: Reads[LotBreakpointDispositionRequest] = Reads {
    case obj: JsObject =>
      for {
        woId <- reqNonEmpty(obj, "workOrderId")
        holdId <- reqNonEmpty(obj, "holdId")
        summary <- reqNonEmpty(obj, "disposition")
      } yield LotBreakpointDispositionRequest(WorkOrderId(woId), HoldId(holdId), summary, optText(obj, "reason"))
    case _ => JsError("object expected")
  }

  // --- Implicit Writes (macro-derived `Json.writes` + `Json.valueFormat` value-class codecs) ---

  private implicit val workOrderIdWrites: Writes[WorkOrderId] = Json.valueFormat[WorkOrderId]
  private implicit val lotIdWrites: Writes[LotId] = Json.valueFormat[LotId]
  private implicit val holdIdWrites: Writes[HoldId] = Json.valueFormat[HoldId]
  private implicit val nodeIdWrites: Writes[NodeId] = Json.valueFormat[NodeId]
  private implicit val areaIdWrites: Writes[AreaId] = Json.valueFormat[AreaId]
  private implicit val equipmentIdWrites: Writes[EquipmentId] = Json.valueFormat[EquipmentId]
  private implicit val bpEscalationLevelWrites: Writes[BreakpointWaitEscalationLevel] =
    Writes(l => JsString(l.name))

  private final case class TokenAuditHttpDto(
      tokenFingerprintSha256: String,
      issuerId: String,
      keyId: String,
      expiresAtMillis: Long,
      issuedAtMillis: Long,
      operatorId: String,
      reason: String
  )
  private implicit val tokenAuditHttpDtoWrites: OWrites[TokenAuditHttpDto] = Json.writes[TokenAuditHttpDto]

  implicit val healthResponseWrites: OWrites[HealthResponse] = Json.writes[HealthResponse]
  implicit val errorResponseWrites: OWrites[ErrorResponse] = Json.writes[ErrorResponse]
  implicit val tokenGenerationsWrites: OWrites[TokenGenerations] = Json.writes[TokenGenerations]
  implicit val issuedTokenResponseWrites: OWrites[IssuedTokenResponse] = Json.writes[IssuedTokenResponse]
  implicit val rotationInitiatedResponseWrites: OWrites[RotationInitiatedResponse] =
    Json.writes[RotationInitiatedResponse]
  implicit val rotationSupersededResponseWrites: OWrites[RotationSupersededResponse] =
    Json.writes[RotationSupersededResponse]
  implicit val unlockExclusionResponseWrites: OWrites[UnlockExclusionResponse] = Json.writes[UnlockExclusionResponse]
  implicit val upsertPolicyResponseWrites: OWrites[UpsertPolicyResponse] = Json.writes[UpsertPolicyResponse]
  implicit val removePolicyResponseWrites: OWrites[RemovePolicyResponse] = Json.writes[RemovePolicyResponse]

  implicit val tokenAuditRecordWrites: OWrites[TokenAuditRecord] = OWrites { a =>
    tokenAuditHttpDtoWrites.writes(
      TokenAuditHttpDto(
        tokenFingerprintSha256 = a.tokenFingerprintSha256,
        issuerId = a.issuerId,
        keyId = a.keyId,
        expiresAtMillis = a.expiresAtMillis,
        issuedAtMillis = a.issuedAtMillis,
        operatorId = a.operatorId,
        reason = a.reason
      )
    )
  }

  implicit val breakpointWaitEntryViewWrites: OWrites[BreakpointWaitEntryView] = Json.writes[BreakpointWaitEntryView]
  implicit val lotBreakpointActionAckWrites: OWrites[LotBreakpointActionAck] = Json.writes[LotBreakpointActionAck]
  implicit val areaMaintenanceActionAckWrites: OWrites[AreaMaintenanceActionAck] = Json.writes[AreaMaintenanceActionAck]
  implicit val equipmentLifecycleActionAckWrites: OWrites[EquipmentLifecycleActionAck] =
    Json.writes[EquipmentLifecycleActionAck]
  implicit val breakpointWaitsResponseWrites: OWrites[BreakpointWaitsResponse] = Json.writes[BreakpointWaitsResponse]
  implicit val tokenAuditsResponseWrites: OWrites[TokenAuditsResponse] = Json.writes[TokenAuditsResponse]

  implicit val controlPlaneViewWrites: OWrites[ControlPlaneView] = OWrites { v =>
    val activeBarrierJs: JsValue = v.activeBarrier match {
      case None => JsNull
      case Some(m) =>
        Json.obj(
          "scope" -> scopeLabel(m.barrier.scope),
          "targetGeneration" -> m.barrier.targetGeneration,
          "expectedAreas" -> m.barrier.expectedAreas.map(_.value).toVector.sorted,
          "ackedAreas" -> m.barrier.ackedAreas.map(_.value).toVector.sorted,
          "pendingAreas" -> m.barrier.pendingAreas.map(_.value).toVector.sorted,
          "phase" -> m.barrier.phase.toString,
          "initiatedAtMillis" -> m.initiatedAtMillis,
          "operatorId" -> m.operatorId,
          "reason" -> m.reason
        )
    }
    Json.obj(
      "controlPlaneId" -> v.controlPlaneId,
      "authoritative" -> Json.obj(
        "system" -> v.authoritative.system,
        "workOrders" -> v.authoritative.workOrders.map { case (k, g) => k.value -> g },
        "lots" -> v.authoritative.lots.map { case (k, g) => k.value -> g },
        "areas" -> v.authoritative.areas.map { case (k, g) => k.value -> g }
      ),
      "activeBarrier" -> activeBarrierJs,
      "excludedAreas" -> v.excludedAreas.map(_.value).toVector.sorted,
      "breakpointRules" -> v.breakpointPolicy.rules.keys.map(_.value).toVector.sorted,
      "recentTokenAudits" -> v.recentTokenAudits,
      "breakpointWaits" -> v.breakpointWaits
    )
  }
}

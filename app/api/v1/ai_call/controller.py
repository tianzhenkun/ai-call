from collections.abc import AsyncGenerator
from datetime import datetime
from typing import Annotated, Literal

from fastapi import (
    APIRouter,
    Body,
    Depends,
    Header,
    HTTPException,
    Path,
    Query,
    Request,
    status,
)
from fastapi.responses import JSONResponse
from google.protobuf.json_format import MessageToDict
from livekit import api
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.v1.ai_call.follow_up_data_schema import FollowUpDataClassificationIn
from app.api.v1.ai_call.model import (
    AiCallAgentProfileModel,
    AiCallHandoffModel,
    AiCallRecordModel,
)
from app.api.v1.system.auth.schema import AuthSchema
from app.common.response import ResponseSchema, SuccessResponse, TableResponse
from app.config.setting import settings
from app.core.dependencies import (
    get_current_user,
    get_current_user_no_tx,
    get_knowledge_manager,
    get_prompt_manager,
)
from app.core.exceptions import CustomException
from app.core.security import OAuth2Schema
from app.services.ai_call.billing_read import (
    CallBillingQuery,
    get_billing_client,
    query_call_billing,
)
from app.services.ai_call.credit_metering import (
    CreditMeteringClient,
    CreditMeteringRejected,
    CreditMeteringUnavailable,
)
from app.services.ai_call.runtime_control.command_repository import (
    IdempotencyConflictError,
    RuntimeCommandRepository,
)
from app.services.ai_call.runtime_control.direct_sip_phone import (
    DirectSipPhoneError,
    prepare_direct_sip_phone,
)
from app.services.ai_call.runtime_control.entry_start_service import (
    RuntimeEntryStartError,
    RuntimeEntryStartService,
    StartEntryRequest,
)
from app.services.ai_call.runtime_control.handoff_repository import (
    HandoffCancelIntent,
    HandoffClaimConflictError,
    HandoffIdempotencyConflictError,
    HandoffNotFoundError,
    HandoffRuntimeModeError,
    HandoffTerminalBarrierError,
    RuntimeHandoffRepository,
)
from app.services.ai_call.runtime_control.health import (
    RuntimeTaskState,
    RuntimeWorkerHealth,
    default_runtime_worker_health,
)
from app.services.ai_call.runtime_control.roles import runtime_control_mode_for_entry
from app.services.ai_call.runtime_control.webhook_service import (
    RuntimeWebhookIngressService,
)

from .outbound.controller import _identity
from .schema import (
    AcceptHandoffOut,
    AcceptHandoffRequest,
    BrowserEventReportRequest,
    CreateHandoffRequest,
    CreateSessionOut,
    CreateSipSessionOut,
    CreateSipSessionRequest,
    CreateWebSessionRequest,
    DialogueSegmentListOut,
    EndSessionOut,
    EventListOut,
    EventOut,
    FailHandoffRequest,
    FinishHandoffRequest,
    HandoffAgentOut,
    HandoffAgentStatusRequest,
    HandoffListOut,
    HandoffOut,
    InterruptSummaryOut,
    PromptCommonConfigOut,
    PromptCommonConfigUpdateRequest,
    PromptComponentOut,
    PromptOptimizeOut,
    PromptOptimizeRequest,
    PromptProfileCreateRequest,
    PromptProfileDraftRequest,
    PromptProfileModuleRequest,
    PromptProfileOut,
    PromptProfilePreviewOut,
    PromptProfilePreviewRequest,
    PromptProfileRevisionRequest,
    PromptVariableWriteRequest,
    PromptProfileUpdateRequest,
    PromptProfileVersionApplicationOut,
    PromptProfileVersionDetailOut,
    PromptProfileVersionOut,
    PromptProfileVersionUpdateRequest,
    QualityDetailOut,
    QualityReviewOut,
    QualityReviewRequest,
    RecordDetailOut,
    RecordEventListOut,
    RecordingOut,
    RuntimeDirectSipStartCallOut,
    RuntimeHandoffCommandOut,
    RuntimeStartCallOut,
    SemanticAnalysisOut,
    SessionStatusOut,
    TokenOut,
)
from .service import (
    AiCallService,
    get_default_ai_call_service,
    schedule_livekit_webhook_event,
)

AiCallRouter = APIRouter(prefix="/ai-call", tags=["智能外呼"])


async def ai_call_db_getter() -> AsyncGenerator[AsyncSession, None]:
    from app.core.dependencies import db_getter

    async for db in db_getter():
        yield db


def get_ai_call_service(
    db: Annotated[AsyncSession, Depends(ai_call_db_getter)],
) -> AiCallService:
    return get_default_ai_call_service(db)


def get_runtime_webhook_ingress_service(
    db: Annotated[AsyncSession, Depends(ai_call_db_getter)],
) -> RuntimeWebhookIngressService:
    return RuntimeWebhookIngressService(db, settings)


def get_runtime_worker_health() -> RuntimeWorkerHealth:
    return default_runtime_worker_health


@AiCallRouter.get(
    "/health",
    summary="智能外呼模块健康检查",
    response_model=None,
)
async def ai_call_health(
    runtime_health: Annotated[
        RuntimeWorkerHealth,
        Depends(get_runtime_worker_health),
    ],
) -> dict[str, str] | JSONResponse:
    snapshot = runtime_health.snapshot()
    if snapshot.state == RuntimeTaskState.FAILED:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "status": "error",
                "runtime": "failed",
                "errorCode": snapshot.error_code or "runtime_task_failed",
            },
        )
    return {"status": "ok"}


@AiCallRouter.post("/livekit-webhook", summary="接收 LiveKit 房间事件")
async def livekit_webhook_controller(
    request: Request,
    ingress_service: Annotated[
        RuntimeWebhookIngressService,
        Depends(get_runtime_webhook_ingress_service),
    ],
    db: Annotated[AsyncSession, Depends(ai_call_db_getter)],
    authorization: Annotated[str | None, Header()] = None,
) -> JSONResponse:
    body = (await request.body()).decode("utf-8")
    auth_token = _livekit_webhook_token(authorization)
    webhook_event = _receive_livekit_webhook(body, auth_token)
    payload = MessageToDict(webhook_event, preserving_proto_field_name=False)
    track = payload.get("track")
    if webhook_event.event == "track_published" and isinstance(track, dict):
        track["type"] = api.TrackType.Name(webhook_event.track.type)
    decision = await ingress_service.receive_livekit(
        event_type=webhook_event.event,
        room_name=webhook_event.room.name or None,
        participant_identity=webhook_event.participant.identity or None,
        payload=payload,
    )
    await db.commit()
    if decision.disposition == "LEGACY":
        result = schedule_livekit_webhook_event(
            event_type=webhook_event.event,
            room_name=webhook_event.room.name or None,
            participant_identity=webhook_event.participant.identity or None,
            payload=payload,
        )
    else:
        result = {
            "persisted": decision.disposition in {"INBOX", "QUARANTINE"},
            "disposition": decision.disposition,
            "rowId": str(decision.row_id) if decision.row_id is not None else None,
            "status": decision.status,
        }
    return SuccessResponse(data=result, msg="接收成功")


def _livekit_webhook_token(authorization: str | None) -> str:
    if not authorization:
        raise HTTPException(status_code=401, detail="LiveKit webhook authorization missing")
    value = authorization.strip()
    prefix = "Bearer "
    if value.lower().startswith(prefix.lower()):
        value = value[len(prefix) :].strip()
    if not value:
        raise HTTPException(status_code=401, detail="LiveKit webhook authorization missing")
    return value


def _receive_livekit_webhook(body: str, auth_token: str):
    try:
        receiver = api.WebhookReceiver(
            api.TokenVerifier(settings.LIVEKIT_API_KEY, settings.LIVEKIT_API_SECRET)
        )
        return receiver.receive(body, auth_token)
    except Exception as exc:
        raise HTTPException(status_code=401, detail="LiveKit webhook authorization invalid") from exc


@AiCallRouter.post(
    "/sessions",
    summary="创建 Web 通话会话",
    response_model=ResponseSchema[CreateSessionOut | RuntimeStartCallOut],
)
async def create_session_controller(
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    request: Annotated[CreateWebSessionRequest, Body()],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    idempotency_key: Annotated[
        str | None,
        Header(alias="Idempotency-Key"),
    ] = None,
) -> JSONResponse:
    tenant_id = str(
        getattr(getattr(auth, "user", None), "tenant_id", "") or ""
    ).strip()
    if not tenant_id:
        raise HTTPException(status_code=401, detail="租户上下文缺失")
    user_id = getattr(auth.user, "user_id", None)
    if runtime_control_mode_for_entry(settings, "web") == "owner_command_v1":
        normalized_idempotency_key = str(idempotency_key or "").strip()
        if not normalized_idempotency_key:
            raise CustomException(
                msg="Web START_CALL 必须提供 Idempotency-Key",
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                data={"errorCode": "IDEMPOTENCY_KEY_REQUIRED"},
            )
        try:
            snapshot = await RuntimeEntryStartService(
                settings=settings,
                repository=RuntimeCommandRepository(auth.db),
            ).submit(
                StartEntryRequest(
                    tenant_id=tenant_id,
                    entry_type="web",
                    idempotency_key=normalized_idempotency_key,
                    payload={
                        "voice_user_id": user_id,
                        **({"model": request.model} if request.model is not None else {}),
                        "voice": request.voice,
                        "business_id": request.business_id,
                        "scene_code": request.scene_code,
                        "business_params": request.business_params,
                    },
                    business_id=request.business_id,
                    scene_code=request.scene_code,
                    allocation_timeout_seconds=(
                        settings.AI_CALL_WEB_ALLOCATION_TIMEOUT_SECONDS
                    ),
                )
            )
        except RuntimeEntryStartError as exc:
            raise CustomException(msg=str(exc), status_code=400) from exc
        except IdempotencyConflictError as exc:
            raise CustomException(
                msg="幂等键已用于不同的请求",
                status_code=status.HTTP_409_CONFLICT,
                data={"errorCode": "IDEMPOTENCY_CONFLICT"},
            ) from exc
        if snapshot is None:
            raise CustomException(
                msg="web 入口仍由 legacy_local 承载",
                status_code=status.HTTP_409_CONFLICT,
            )
        return SuccessResponse(
            data=RuntimeStartCallOut(
                command_id=str(snapshot.command_id),
                call_id=snapshot.call_id,
                command_seq=str(snapshot.command_seq),
                command_type=snapshot.command_type,
                status=snapshot.status,
            ),
            msg="START_CALL 已受理",
            status_code=status.HTTP_202_ACCEPTED,
        )

    result = await service.create_web_session(
        **({"model": request.model} if request.model is not None else {}),
        voice=request.voice,
        prompt=None,
        business_id=request.business_id,
        scene_code=request.scene_code,
        business_params=request.business_params,
        tenant_id=tenant_id,
        user_id=user_id,
    )
    return SuccessResponse(
        data=CreateSessionOut.model_validate(result),
        msg="创建成功",
    )


async def _get_sip_session_auth(
    request: Request,
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    token: Annotated[str | None, Depends(OAuth2Schema)],
) -> AuthSchema | None:
    record_service = getattr(service, "record_service", None)
    repository = getattr(record_service, "repository", None)
    db = getattr(repository, "db", None)
    if not settings.JWT_ENABLE and runtime_control_mode_for_entry(settings, "direct_sip") != "owner_command_v1":
        return None
    if db is None:
        raise CustomException(
            msg="Direct SIP 认证数据库会话缺失",
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )
    auth = await get_current_user(request=request, db=db, redis=None, token=token)
    if settings.JWT_ENABLE and not settings.AI_CALL_DIRECT_SIP_ENABLED and not auth.is_platform_admin:
        raise CustomException(
            msg="生产环境禁止旁路直拨 SIP，请通过正式外呼任务发起呼叫",
            code=10403,
            status_code=403,
        )
    return auth


def _is_record_tenant_scope(auth: AuthSchema) -> bool:
    fn = getattr(auth, "is_tenant_scope", None)
    return bool(fn("reach:record")) if callable(fn) else False


async def _require_authenticated_session_access(
    request: Request,
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    token: Annotated[str | None, Depends(OAuth2Schema)],
) -> None:
    """封堵旧版 /sessions/{callId}/* 免鉴权跨租户访问漏洞；写操作/重签 Token 严禁同租户跨归属人操作。"""
    if not settings.JWT_ENABLE:
        return
    record_service = getattr(service, "record_service", None)
    repository = getattr(record_service, "repository", None)
    db = getattr(repository, "db", None)
    if db is None:
        raise CustomException(msg="认证已失效", code=10401, status_code=401)
    auth = await get_current_user(request=request, db=db, redis=None, token=token)
    tenant_id, user_id = _identity(auth)
    is_read = request.method == "GET"
    await service.require_record_for_tenant(
        tenant_id=tenant_id,
        call_id=call_id,
        user_id=(None if (is_read and _is_record_tenant_scope(auth)) else user_id),
        allow_assigned_follow_up=is_read,
    )


async def _require_legacy_handoff_access(
    request: Request,
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    token: Annotated[str | None, Depends(OAuth2Schema)],
) -> None:
    """封堵旧版无鉴权 /handoffs/* 与 /handoff-agents/* 路由，并严格校验租户归属。"""
    if not settings.JWT_ENABLE:
        return
    if not settings.AI_CALL_HUMAN_WORKBENCH_ENABLED:
        raise CustomException(msg="人工坐席与转人工功能当前未启用", code=10403, status_code=403)
    record_service = getattr(service, "record_service", None)
    repository = getattr(record_service, "repository", None)
    db = getattr(repository, "db", None)
    if db is None:
        raise CustomException(msg="认证已失效", code=10401, status_code=401)
    auth = await get_current_user(request=request, db=db, redis=None, token=token)
    if not auth.is_tenant_admin and auth.permissions.isdisjoint({"ai_call:agent:console", "ai_call:agent:manage", "*:*:*"}):
        raise CustomException(msg="无权限操作", code=10403, status_code=403)
    tenant_id, _ = _identity(auth)
    handoff_id = (request.path_params or {}).get("handoffId")
    if handoff_id:
        handoff_tenant = await db.scalar(
            select(AiCallHandoffModel.tenant_id).where(AiCallHandoffModel.handoff_id == str(handoff_id))
        )
        if handoff_tenant is None or handoff_tenant != tenant_id:
            raise CustomException(msg="转人工任务不存在", status_code=404)
    elif not auth.is_platform_admin:
        # 旧版无 tenant_id 参数的 /handoffs/joinable 与 /handoff-agents/* 严禁多租户普通坐席跨租户调用，统一走 /agent-console/*
        raise CustomException(msg="请使用企业坐席工作台接口访问转人工队列", code=10403, status_code=403)


@AiCallRouter.post(
    "/sip-sessions",
    summary="创建 SIP 外呼会话",
    response_model=ResponseSchema[
        CreateSipSessionOut | RuntimeDirectSipStartCallOut
    ],
)
async def create_sip_session_controller(
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    request: Annotated[CreateSipSessionRequest, Body()],
    auth: Annotated[AuthSchema | None, Depends(_get_sip_session_auth)] = None,
    idempotency_key: Annotated[
        str | None,
        Header(alias="Idempotency-Key"),
    ] = None,
) -> JSONResponse:
    user_id = getattr(getattr(auth, "user", None), "user_id", None)
    tenant_id = str(getattr(getattr(auth, "user", None), "tenant_id", "") or "").strip()
    if runtime_control_mode_for_entry(settings, "direct_sip") == "owner_command_v1":
        tenant_id = str(
            getattr(getattr(auth, "user", None), "tenant_id", "") or ""
        ).strip()
        if not tenant_id:
            raise HTTPException(status_code=401, detail="租户上下文缺失")
        normalized_idempotency_key = str(idempotency_key or "").strip()
        if not normalized_idempotency_key:
            raise CustomException(
                msg="Direct SIP START_CALL 必须提供 Idempotency-Key",
                status_code=status.HTTP_400_BAD_REQUEST,
                data={"errorCode": "IDEMPOTENCY_KEY_REQUIRED"},
            )
        try:
            phone = prepare_direct_sip_phone(request.callee_phone_number)
            snapshot = await RuntimeEntryStartService(
                settings=settings,
                repository=RuntimeCommandRepository(auth.db),
            ).submit(
                StartEntryRequest(
                    tenant_id=tenant_id,
                    entry_type="direct_sip",
                    idempotency_key=normalized_idempotency_key,
                    payload={
                        "voice_user_id": user_id,
                        **({"model": request.model} if request.model is not None else {}),
                        "voice": request.voice,
                        "business_id": request.business_id,
                        "scene_code": request.scene_code,
                        "business_params": request.business_params,
                        "ringing_timeout_seconds": request.ringing_timeout_seconds,
                    },
                    business_id=request.business_id,
                    scene_code=request.scene_code,
                    allocation_timeout_seconds=(
                        settings.AI_CALL_DIRECT_SIP_ALLOCATION_TIMEOUT_SECONDS
                    ),
                    callee_phone_number=phone.plaintext,
                )
            )
        except IdempotencyConflictError as exc:
            raise CustomException(
                msg="幂等键已用于不同的请求",
                status_code=status.HTTP_409_CONFLICT,
                data={"errorCode": "IDEMPOTENCY_CONFLICT"},
            ) from exc
        except (DirectSipPhoneError, RuntimeEntryStartError) as exc:
            raise CustomException(
                msg=str(exc),
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                data={"errorCode": "INVALID_START_REQUEST"},
            ) from exc
        if snapshot is None:
            raise CustomException(
                msg="Direct SIP 入口未启用 Owner Command 模式",
                status_code=status.HTTP_409_CONFLICT,
                data={"errorCode": "LEGACY_ENTRY_ACTIVE"},
            )
        return SuccessResponse(
            data=RuntimeDirectSipStartCallOut(
                command_id=str(snapshot.command_id),
                call_id=snapshot.call_id,
                command_seq=str(snapshot.command_seq),
                command_type=snapshot.command_type,
                status=snapshot.status,
                callee_phone_number_masked=phone.masked,
            ),
            msg="START_CALL 已受理",
            status_code=status.HTTP_202_ACCEPTED,
        )

    try:
        result = await service.create_sip_session(
            tenant_id=tenant_id or None,
            user_id=user_id,
            **({"model": request.model} if request.model is not None else {}),
            callee_phone_number=request.callee_phone_number,
            voice=request.voice,
            business_id=request.business_id,
            scene_code=request.scene_code,
            business_params=request.business_params,
            ringing_timeout_seconds=request.ringing_timeout_seconds,
        )
    except CustomException:
        await _commit_ai_call_record_audit(service)
        raise
    return SuccessResponse(
        data=CreateSipSessionOut.model_validate(result),
        msg="创建成功",
    )


async def _commit_ai_call_record_audit(service: AiCallService) -> None:
    record_service = getattr(service, "record_service", None)
    repository = getattr(record_service, "repository", None)
    db = getattr(repository, "db", None)
    if db is not None:
        await db.commit()


async def _require_record_for_current_tenant(
    request: Request,
    call_id: Annotated[str, Path(alias="callId")],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> None:
    tenant_id, user_id = _identity(auth)
    await service.require_record_for_tenant(
        tenant_id=tenant_id,
        call_id=call_id,
        user_id=None if _is_record_tenant_scope(auth) else user_id,
        allow_assigned_follow_up=request.method == "GET",
    )


async def _require_writable_record_for_current_tenant(
    call_id: Annotated[str, Path(alias="callId")],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> None:
    """通话记录写操作（重分析/复核/质检评分）严格校验归属人（防 TENANT 读视角越权修改同事记录）。"""
    tenant_id, user_id = _identity(auth)
    await service.require_record_for_tenant(
        tenant_id=tenant_id,
        call_id=call_id,
        user_id=None if _is_record_tenant_scope(auth) else user_id,
        allow_assigned_follow_up=False,
    )
    if getattr(auth, "data_view", None) is not None and _is_record_tenant_scope(auth):
        from lingchen_sdk.auth import AssetWritePolicy
        from app.api.v1.ai_call.outbound.rule_task_model import AiCallOutboundAttemptModel, AiCallOutboundTaskModel

        row = (
            await auth.db.execute(
                select(AiCallRecordModel.created_by, AiCallOutboundTaskModel.created_by)
                .outerjoin(
                    AiCallOutboundAttemptModel,
                    (AiCallOutboundAttemptModel.tenant_id == AiCallRecordModel.tenant_id)
                    & (AiCallOutboundAttemptModel.call_id == AiCallRecordModel.call_id),
                )
                .outerjoin(
                    AiCallOutboundTaskModel,
                    (AiCallOutboundTaskModel.tenant_id == AiCallOutboundAttemptModel.tenant_id)
                    & (AiCallOutboundTaskModel.id == AiCallOutboundAttemptModel.task_id),
                )
                .where(
                    AiCallRecordModel.tenant_id == tenant_id,
                    AiCallRecordModel.call_id == call_id,
                )
                .limit(1)
            )
        ).first()
        record_owner_id = (row[0] if row and row[0] is not None else (row[1] if row else None))
        auth.assert_writable(
            record_owner_id,
            policy=AssetWritePolicy.PERSONAL_WORKFLOW,
            resource_code="reach:record",
            action="操作",
            resource_label="通话记录",
        )


async def _after_call_record_operator_scope(auth: AuthSchema) -> str | None:
    user = auth.user
    if user is None:
        raise CustomException(msg="认证已失效", code=10401, status_code=401)
    if (
        not settings.JWT_ENABLE
        or user.is_superuser
        or not auth.permissions.isdisjoint({"ai_call:agent:manage", "*:*:*"})
    ):
        return None
    if auth.permissions.isdisjoint({"ai_call:agent:console", "*:*:*"}):
        raise CustomException(msg="无权限操作", code=10403, status_code=403)
    profile = await auth.db.scalar(
        select(AiCallAgentProfileModel).where(
            AiCallAgentProfileModel.tenant_id == user.tenant_id,
            AiCallAgentProfileModel.user_id == user.id,
            AiCallAgentProfileModel.enabled.is_(True),
        )
    )
    if profile is None:
        raise CustomException(msg="当前账号未开通坐席功能", code=10403, status_code=403)
    return profile.agent_identity


@AiCallRouter.get("/prompt-variables", summary="查询租户公共变量和引用场景")
async def list_prompt_variables(
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    db: Annotated[AsyncSession, Depends(ai_call_db_getter)],
) -> JSONResponse:
    from app.services.ai_call.prompt_variables import get_library

    tenant_id, _ = _identity(auth)
    return SuccessResponse(data=await get_library(db, tenant_id))


async def _write_variable(auth, db, revision, old_key=None, variable=None):
    from lingchen_sdk.auth import AssetWritePolicy

    from app.services.ai_call.prompt_variables import change_library

    tenant_id, user_id = _identity(auth)

    def authorize(owner):
        if getattr(auth, "data_view", None) is not None:
            auth.assert_writable(
                owner, policy=AssetWritePolicy.SHARED_LIBRARY, resource_code="reach:prompt",
                resource_label="公共变量", action="修改" if variable else "删除",
            )

    return SuccessResponse(data=await change_library(
        db, tenant_id, user_id, revision=revision, old_key=old_key, variable=variable, authorize=authorize,
    ))


@AiCallRouter.post("/prompt-variables", summary="新增公共变量")
async def create_prompt_variable(
    request: PromptVariableWriteRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    db: Annotated[AsyncSession, Depends(ai_call_db_getter)],
) -> JSONResponse:
    return await _write_variable(auth, db, request.expected_revision, variable=request)


@AiCallRouter.put("/prompt-variables/{key}", summary="修改公共变量")
async def update_prompt_variable(
    key: str,
    request: PromptVariableWriteRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    db: Annotated[AsyncSession, Depends(ai_call_db_getter)],
) -> JSONResponse:
    return await _write_variable(auth, db, request.expected_revision, key, request)


@AiCallRouter.delete("/prompt-variables/{key}", summary="删除未使用的公共变量")
async def delete_prompt_variable(
    key: str,
    expected_revision: Annotated[int, Query(alias="expectedRevision", ge=0)],
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    db: Annotated[AsyncSession, Depends(ai_call_db_getter)],
) -> JSONResponse:
    return await _write_variable(auth, db, expected_revision, key)


@AiCallRouter.get(
    "/prompt-profiles",
    summary="查询业务提示词配置列表",
)
async def list_prompt_profiles_controller(
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    scene_code: Annotated[str | None, Query(alias="sceneCode")] = None,
    page_num: Annotated[int, Query(alias="pageNum", ge=1)] = 1,
    page_size: Annotated[int, Query(alias="pageSize", ge=1, le=1000)] = 20,
    include_drafts: Annotated[bool, Query(alias="includeDrafts")] = False,
    name: Annotated[str | None, Query(max_length=100)] = None,
    lifecycle_status: Annotated[Literal["DRAFT", "READY"] | None, Query(alias="lifecycleStatus")] = None,
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.list_prompt_profiles(
        tenant_id=tenant_id,
        scene_code=scene_code,
        page_num=page_num,
        page_size=page_size,
        include_drafts=include_drafts,
        name=name,
        lifecycle_status=lifecycle_status,
    )
    return TableResponse(rows=result["rows"], total=result["total"], msg="查询成功")


@AiCallRouter.get("/prompt-profiles/check-name", summary="检查场景名称是否可用")
async def check_prompt_name_controller(
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    name: Annotated[str, Query(min_length=1, max_length=100)],
    exclude_profile_id: Annotated[int | None, Query(alias="excludeProfileId")] = None,
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    return SuccessResponse(data=await service.check_prompt_profile_name(
        tenant_id=tenant_id, name=name, exclude_profile_id=exclude_profile_id,
    ))


@AiCallRouter.get("/prompt-profiles/by-creation-key", summary="核对新建场景保存结果")
async def get_prompt_by_creation_key_controller(
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    creation_key: Annotated[str, Query(alias="creationKey", min_length=1, max_length=100)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    return SuccessResponse(data=PromptProfileOut.model_validate(await service.get_prompt_profile_by_creation_key(
        tenant_id=tenant_id, creation_key=creation_key,
    )))


def _is_knowledge_tenant_shared(auth: AuthSchema) -> bool:
    return bool(
        getattr(auth, "data_view", None) is not None
        and auth.is_tenant_scope("reach:knowledge", respect_global_self_view=False)
    )


async def _assert_prompt_profile_writable(
    auth: AuthSchema,
    tenant_id: str,
    profile_id: int,
    *,
    action: str,
) -> None:
    if getattr(auth, "data_view", None) is None:
        return
    from lingchen_sdk.auth import AssetWritePolicy
    from app.api.v1.ai_call.model import AiCallPromptProfileModel

    profile = await auth.db.get(AiCallPromptProfileModel, profile_id)
    if profile is None or profile.tenant_id != tenant_id or profile.deleted_at is not None:
        return
    auth.assert_writable(
        profile.created_by,
        policy=AssetWritePolicy.SHARED_LIBRARY,
        resource_code="reach:prompt",
        action=action,
        resource_label="业务场景话术",
    )


@AiCallRouter.post("/prompt-profiles/drafts", summary="首次模块保存创建草稿")
async def create_prompt_draft_controller(
    request: PromptProfileDraftRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    if request.knowledge_item_ids is not None or request.knowledge_version_snapshot_hash is not None:
        await get_knowledge_manager(auth)
    tenant_id, user_id = _identity(auth)
    return SuccessResponse(data=PromptProfileOut.model_validate(await service.create_prompt_profile_draft(
        tenant_id=tenant_id,
        values=request.model_dump(exclude_unset=True),
        created_by=user_id,
        knowledge_tenant_shared=_is_knowledge_tenant_shared(auth),
    )))


@AiCallRouter.patch("/prompt-profiles/{profileId}", summary="保存指定场景模块")
async def save_prompt_module_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    request: PromptProfileModuleRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    await _assert_prompt_profile_writable(auth, tenant_id, profile_id, action="修改")
    return SuccessResponse(data=PromptProfileOut.model_validate(await service.save_prompt_profile_module(
        tenant_id=tenant_id,
        profile_id=profile_id,
        values=request.model_dump(exclude_unset=True),
        created_by=user_id,
        knowledge_tenant_shared=_is_knowledge_tenant_shared(auth),
    )))


@AiCallRouter.get("/prompt-profiles/{profileId}/deletion-check", summary="检查场景删除占用")
async def check_prompt_deletion_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    return SuccessResponse(data=await service.check_prompt_profile_deletion(tenant_id=tenant_id, profile_id=profile_id))


@AiCallRouter.delete("/prompt-profiles/{profileId}", summary="删除场景，保留历史")
async def delete_prompt_profile_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    request: PromptProfileRevisionRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    await _assert_prompt_profile_writable(auth, tenant_id, profile_id, action="删除")
    return SuccessResponse(data=await service.delete_prompt_profile(
        tenant_id=tenant_id, profile_id=profile_id,
        expected_revision=request.expected_revision, deleted_by=user_id,
    ))


@AiCallRouter.get(
    "/prompt-profiles/{profileId}",
    summary="查询业务提示词配置详情",
    response_model=ResponseSchema[PromptProfileOut],
)
async def get_prompt_profile_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.get_prompt_profile(tenant_id=tenant_id, profile_id=profile_id)
    return SuccessResponse(data=PromptProfileOut.model_validate(result), msg="查询成功")


@AiCallRouter.post(
    "/prompt-profiles",
    summary="新增业务提示词配置",
    response_model=ResponseSchema[PromptProfileOut],
)
async def create_prompt_profile_controller(
    request: PromptProfileCreateRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    if request.knowledge_item_ids is not None or request.knowledge_version_snapshot_hash is not None:
        await get_knowledge_manager(auth)
    tenant_id, user_id = _identity(auth)
    user = auth.user
    result = await service.create_prompt_profile(
        tenant_id=tenant_id,
        values=request.model_dump(),
        created_by=user_id,
        created_by_name=(
            getattr(user, "nick_name", None) or getattr(user, "user_name", None)
        ),
        knowledge_tenant_shared=_is_knowledge_tenant_shared(auth),
    )
    return SuccessResponse(data=PromptProfileOut.model_validate(result), msg="创建成功")


@AiCallRouter.put(
    "/prompt-profiles/{profileId}",
    summary="修改业务提示词配置",
    response_model=ResponseSchema[PromptProfileOut],
)
async def update_prompt_profile_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    request: PromptProfileUpdateRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    await _assert_prompt_profile_writable(auth, tenant_id, profile_id, action="修改")
    user = auth.user
    values = request.model_dump()
    knowledge_snapshot_hash = values.pop("knowledge_version_snapshot_hash")
    result = await service.update_prompt_profile(
        tenant_id=tenant_id,
        profile_id=profile_id,
        values=values,
        knowledge_version_snapshot_hash=knowledge_snapshot_hash,
        created_by=user_id,
        created_by_name=(
            getattr(user, "nick_name", None) or getattr(user, "user_name", None)
        ),
        knowledge_tenant_shared=_is_knowledge_tenant_shared(auth),
    )
    return SuccessResponse(data=PromptProfileOut.model_validate(result), msg="保存成功")


@AiCallRouter.get(
    "/prompt-components",
    summary="查询平台公共提示词组件",
)
async def list_prompt_components_controller(
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    _ = auth
    result = await service.list_prompt_components()
    rows = [PromptComponentOut.model_validate(row) for row in result["rows"]]
    return TableResponse(rows=rows, total=result["total"], msg="查询成功")


@AiCallRouter.get(
    "/prompt-common-config",
    summary="查询通用业务提示词",
    response_model=ResponseSchema[PromptCommonConfigOut],
)
async def get_prompt_common_config_controller(
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.get_prompt_common_config(tenant_id=tenant_id)
    return SuccessResponse(data=PromptCommonConfigOut.model_validate(result), msg="查询成功")


@AiCallRouter.put(
    "/prompt-common-config",
    summary="保存通用业务提示词",
    response_model=ResponseSchema[PromptCommonConfigOut],
)
async def update_prompt_common_config_controller(
    request: PromptCommonConfigUpdateRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    if settings.JWT_ENABLE and getattr(auth, "data_view", None) is not None and not auth.is_tenant_admin:
        raise CustomException(msg="仅企业管理员可修改企业通用业务提示词", code=10403, status_code=403)
    tenant_id, _ = _identity(auth)
    result = await service.update_prompt_common_config(
        tenant_id=tenant_id,
        content=request.content,
    )
    return SuccessResponse(data=PromptCommonConfigOut.model_validate(result), msg="保存成功")


@AiCallRouter.post(
    "/prompt-profiles/ai-optimize",
    summary="AI 生成或优化业务提示词",
    response_model=ResponseSchema[PromptOptimizeOut],
)
async def optimize_prompt_profile_controller(
    request: PromptOptimizeRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.optimize_prompt(
        tenant_id=tenant_id,
        values=request.model_dump(),
    )
    return SuccessResponse(data=PromptOptimizeOut.model_validate(result), msg="生成成功")


@AiCallRouter.post(
    "/prompt-profiles/preview",
    summary="预览最终提示词",
    response_model=ResponseSchema[PromptProfilePreviewOut],
)
async def preview_prompt_profile_controller(
    request: PromptProfilePreviewRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.preview_prompt_profile(
        tenant_id=tenant_id,
        business_id=request.business_id,
        scene_code=request.scene_code,
        business_params=request.business_params,
        prompt=None,
        prompt_text=request.prompt_text,
        opening_message=request.opening_message,
        opening_barge_in_enabled=request.opening_barge_in_enabled,
        product_info=request.product_info,
        variables=[item.model_dump() for item in request.variables] if request.variables is not None else None,
        profile_id=request.profile_id,
    )
    return SuccessResponse(data=PromptProfilePreviewOut.model_validate(result), msg="预览成功")


@AiCallRouter.get(
    "/prompt-profiles/{profileId}/versions",
    summary="查询业务提示词历史版本",
)
async def list_prompt_profile_versions_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.list_prompt_profile_versions(
        tenant_id=tenant_id,
        profile_id=profile_id,
    )
    rows = [PromptProfileVersionOut.model_validate(row) for row in result["rows"]]
    return TableResponse(rows=rows, total=result["total"], msg="查询成功")


@AiCallRouter.get(
    "/prompt-profiles/{profileId}/version-applications",
    summary="查询业务提示词版本切换记录",
)
async def list_prompt_profile_version_applications_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.list_prompt_profile_version_applications(
        tenant_id=tenant_id,
        profile_id=profile_id,
    )
    rows = [
        PromptProfileVersionApplicationOut.model_validate(row)
        for row in result["rows"]
    ]
    return TableResponse(rows=rows, total=result["total"], msg="查询成功")


@AiCallRouter.get(
    "/prompt-profiles/{profileId}/versions/{versionId}",
    summary="查询业务提示词版本详情",
    response_model=ResponseSchema[PromptProfileVersionDetailOut],
)
async def get_prompt_profile_version_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    version_id: Annotated[int, Path(alias="versionId")],
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.get_prompt_profile_version(
        tenant_id=tenant_id,
        profile_id=profile_id,
        version_id=version_id,
    )
    return SuccessResponse(
        data=PromptProfileVersionDetailOut.model_validate(result),
        msg="查询成功",
    )


@AiCallRouter.post(
    "/prompt-profiles/{profileId}/versions/{versionId}/apply",
    summary="应用业务提示词历史版本",
    response_model=ResponseSchema[PromptProfileOut],
)
async def apply_prompt_profile_version_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    version_id: Annotated[int, Path(alias="versionId")],
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    request: PromptProfileRevisionRequest,
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    await _assert_prompt_profile_writable(auth, tenant_id, profile_id, action="应用历史版本")
    user = auth.user
    result = await service.apply_prompt_profile_version(
        tenant_id=tenant_id,
        profile_id=profile_id,
        version_id=version_id,
        expected_revision=request.expected_revision,
        applied_by=user_id,
        applied_by_name=(
            getattr(user, "nick_name", None) or getattr(user, "user_name", None)
        ),
    )
    return SuccessResponse(data=PromptProfileOut.model_validate(result), msg="应用成功")


@AiCallRouter.patch(
    "/prompt-profiles/{profileId}/versions/{versionId}",
    summary="修改业务提示词版本名称",
    response_model=ResponseSchema[PromptProfileVersionOut],
)
async def update_prompt_profile_version_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    version_id: Annotated[int, Path(alias="versionId")],
    request: PromptProfileVersionUpdateRequest,
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    await _assert_prompt_profile_writable(auth, tenant_id, profile_id, action="修改版本名称")
    result = await service.update_prompt_profile_version_name(
        tenant_id=tenant_id,
        profile_id=profile_id,
        version_id=version_id,
        version_name=request.version_name,
        expected_revision=request.expected_revision,
    )
    return SuccessResponse(
        data=PromptProfileVersionOut.model_validate(result),
        msg="修改成功",
    )


@AiCallRouter.delete(
    "/prompt-profiles/{profileId}/versions/{versionId}",
    summary="删除业务提示词历史版本",
)
async def delete_prompt_profile_version_controller(
    profile_id: Annotated[int, Path(alias="profileId")],
    version_id: Annotated[int, Path(alias="versionId")],
    auth: Annotated[AuthSchema, Depends(get_prompt_manager)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    expected_revision: Annotated[int, Query(alias="expectedRevision", ge=1)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    await _assert_prompt_profile_writable(auth, tenant_id, profile_id, action="删除历史版本")
    await service.delete_prompt_profile_version(
        tenant_id=tenant_id,
        profile_id=profile_id,
        version_id=version_id,
        expected_revision=expected_revision,
    )
    return SuccessResponse(data=None, msg="删除成功")


@AiCallRouter.get(
    "/records",
    summary="查询通话记录列表",
)
async def list_records_controller(
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    call_id: Annotated[str | None, Query(alias="callId")] = None,
    task_id: Annotated[int | None, Query(alias="taskId", gt=0)] = None,
    target_id: Annotated[int | None, Query(alias="targetId", gt=0)] = None,
    phone_number: Annotated[str | None, Query(alias="phoneNumber")] = None,
    customer_name: Annotated[str | None, Query(alias="customerName")] = None,
    call_result: Annotated[str | None, Query(alias="callResult")] = None,
    customer_intent: Annotated[
        Literal["positive", "neutral", "negative", "pending", "failed"] | None,
        Query(alias="customerIntent"),
    ] = None,
    classification_review_status: Annotated[
        Literal["suggested", "reviewed"] | None,
        Query(alias="classificationReviewStatus"),
    ] = None,
    follow_up_status: Annotated[
        Literal[
            "pending",
            "processing",
            "completed",
            "closed",
            "none",
        ]
        | None,
        Query(alias="followUpStatus"),
    ] = None,
    after_call_result_status: Annotated[
        Literal["all", "pending", "submitted", "not_applicable"] | None,
        Query(alias="afterCallResultStatus"),
    ] = None,
    business_type: Annotated[str | None, Query(alias="businessType")] = None,
    business_id: Annotated[str | None, Query(alias="businessId")] = None,
    status: str | None = None,
    entry_type: Annotated[str | None, Query(alias="entryType")] = None,
    formal_outbound_only: Annotated[
        bool,
        Query(alias="formalOutboundOnly"),
    ] = False,
    started_at_begin: Annotated[datetime | None, Query(alias="startedAtBegin")] = None,
    started_at_end: Annotated[datetime | None, Query(alias="startedAtEnd")] = None,
    owner_user_id: Annotated[int | None, Query(alias="ownerUserId", gt=0)] = None,
    page_num: Annotated[int, Query(alias="pageNum", ge=1)] = 1,
    page_size: Annotated[int, Query(alias="pageSize", ge=1, le=1000)] = 10,
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    effective_user_id: int | None
    if _is_record_tenant_scope(auth):
        effective_user_id = owner_user_id
    else:
        if owner_user_id is not None and owner_user_id != user_id:
            return TableResponse(rows=[], total=0, msg="查询成功")
        effective_user_id = user_id
    result = await service.list_records(
        tenant_id=tenant_id,
        user_id=effective_user_id,
        call_id=call_id,
        task_id=task_id,
        target_id=target_id,
        phone_number=phone_number,
        customer_name=customer_name,
        call_result=call_result,
        customer_intent=customer_intent,
        classification_review_status=classification_review_status,
        follow_up_status=follow_up_status,
        after_call_result_status=after_call_result_status,
        operator_agent_identity=(
            await _after_call_record_operator_scope(auth)
            if after_call_result_status not in {None, "all"}
            else None
        ),
        business_type=business_type,
        business_id=business_id,
        status=status,
        entry_type=entry_type,
        formal_outbound_only=formal_outbound_only,
        started_at_begin=started_at_begin,
        started_at_end=started_at_end,
        page_num=page_num,
        page_size=page_size,
    )
    return TableResponse(rows=result["rows"], total=result["total"], msg="查询成功")


@AiCallRouter.post("/records/billing/query", summary="按通话记录批量查询费用")
async def query_record_billing_controller(
    data: CallBillingQuery,
    auth: Annotated[AuthSchema, Depends(get_current_user_no_tx)],
    client: Annotated[CreditMeteringClient, Depends(get_billing_client)],
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    effective_user_id = None if _is_record_tenant_scope(auth) else user_id
    try:
        items = await query_call_billing(
            auth.db,
            tenant_id=tenant_id,
            user_id=effective_user_id,
            call_ids=data.call_ids,
            client=client,
        )
    except (CreditMeteringUnavailable, CreditMeteringRejected) as exc:
        raise CustomException(msg=f"通话费用核对失败：{exc}", status_code=503) from exc
    return SuccessResponse(data={"items": items})


@AiCallRouter.get(
    "/records/{callId}",
    summary="查询通话记录详情",
    response_model=ResponseSchema[RecordDetailOut],
    dependencies=[Depends(_require_record_for_current_tenant)],
)
async def get_record_detail_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.get_record_detail(call_id)
    return SuccessResponse(data=RecordDetailOut.model_validate(result), msg="查询成功")


@AiCallRouter.get(
    "/records/{callId}/events",
    summary="查询通话记录事件",
    response_model=ResponseSchema[RecordEventListOut],
    dependencies=[Depends(_require_record_for_current_tenant)],
)
async def list_record_events_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    limit: Annotated[int, Query(ge=1, le=1000)] = 200,
    after_event_id: Annotated[str | None, Query(alias="afterEventId")] = None,
    event_type: Annotated[str | None, Query(alias="eventType")] = None,
    source: str | None = None,
) -> JSONResponse:
    result = await service.list_record_events(
        call_id=call_id,
        limit=limit,
        after_event_id=after_event_id,
        event_type=event_type,
        source=source,
    )
    return SuccessResponse(data=RecordEventListOut.model_validate(result), msg="查询成功")


@AiCallRouter.get(
    "/records/{callId}/interrupt-summary",
    summary="查询通话打断摘要",
    response_model=ResponseSchema[InterruptSummaryOut],
    dependencies=[Depends(_require_record_for_current_tenant)],
)
async def get_record_interrupt_summary_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.get_record_interrupt_summary(call_id)
    return SuccessResponse(data=InterruptSummaryOut.model_validate(result), msg="查询成功")


@AiCallRouter.get(
    "/records/{callId}/semantic-analysis",
    summary="查询通话语义分析",
    response_model=ResponseSchema[SemanticAnalysisOut | None],
    dependencies=[Depends(_require_record_for_current_tenant)],
)
async def get_record_semantic_analysis_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.get_record_semantic_analysis(call_id)
    return SuccessResponse(
        data=SemanticAnalysisOut.model_validate(result) if result else None,
        msg="查询成功",
    )


@AiCallRouter.post(
    "/records/{callId}/semantic-analysis/reanalyze",
    summary="重新生成通话语义分析",
    response_model=ResponseSchema[SemanticAnalysisOut],
    dependencies=[Depends(_require_writable_record_for_current_tenant)],
)
async def reanalyze_record_semantic_analysis_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.reanalyze_record_semantic_analysis(call_id)
    return SuccessResponse(data=SemanticAnalysisOut.model_validate(result), msg="重分析完成")


@AiCallRouter.post(
    "/records/{callId}/classification-review",
    summary="复核 AI 客户分类",
    response_model=ResponseSchema[SemanticAnalysisOut],
    dependencies=[Depends(_require_writable_record_for_current_tenant)],
)
async def review_record_classification_controller(
    call_id: Annotated[str, Path(alias="callId")],
    request: FollowUpDataClassificationIn,
    idempotency_key: Annotated[
        str,
        Header(alias="Idempotency-Key", min_length=1, max_length=128),
    ],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    user = auth.user
    reviewed_by_name = (
        getattr(user, "nick_name", None)
        or getattr(user, "user_name", None)
        if user is not None
        else None
    )
    result = await service.review_record_classification(
        tenant_id=tenant_id,
        call_id=call_id,
        request=request,
        idempotency_key=idempotency_key,
        reviewed_by=str(user_id),
        reviewed_by_name=reviewed_by_name,
    )
    await auth.db.commit()
    return SuccessResponse(data=SemanticAnalysisOut.model_validate(result), msg="确认成功")


@AiCallRouter.get(
    "/records/{callId}/quality",
    summary="查询通话质检评分",
    response_model=ResponseSchema[QualityDetailOut],
    dependencies=[Depends(_require_record_for_current_tenant)],
)
async def get_record_quality_controller(
    call_id: Annotated[str, Path(alias="callId")],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.get_record_quality(tenant_id=tenant_id, call_id=call_id)
    return SuccessResponse(data=QualityDetailOut.model_validate(result), msg="查询成功")


@AiCallRouter.post(
    "/records/{callId}/quality/score",
    summary="立即生成通话质检评分",
    response_model=ResponseSchema[QualityDetailOut],
    dependencies=[Depends(_require_writable_record_for_current_tenant)],
)
async def score_record_quality_controller(
    call_id: Annotated[str, Path(alias="callId")],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.score_record_quality(tenant_id=tenant_id, call_id=call_id)
    return SuccessResponse(data=QualityDetailOut.model_validate(result), msg="评分完成")


@AiCallRouter.post(
    "/records/{callId}/quality-review",
    summary="保存通话人工质检结果",
    response_model=ResponseSchema[QualityReviewOut],
    dependencies=[Depends(_require_writable_record_for_current_tenant)],
)
async def save_record_quality_review_controller(
    call_id: Annotated[str, Path(alias="callId")],
    request: QualityReviewRequest,
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    user = auth.user
    reviewed_by_name = (
        getattr(user, "nick_name", None)
        or getattr(user, "user_name", None)
        if user is not None
        else None
    )
    result = await service.save_record_quality_review(
        tenant_id=tenant_id,
        call_id=call_id,
        quality_result=request.quality_result,
        quality_reason=request.quality_reason,
        reviewed_by=str(user_id),
        reviewed_by_name=reviewed_by_name,
    )
    return SuccessResponse(data=QualityReviewOut.model_validate(result), msg="保存成功")


@AiCallRouter.get(
    "/records/{callId}/recording",
    summary="查询通话录音",
    response_model=ResponseSchema[RecordingOut | None],
    dependencies=[Depends(_require_record_for_current_tenant)],
)
async def get_recording_controller(
    call_id: Annotated[str, Path(alias="callId")],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.get_recording(tenant_id=tenant_id, call_id=call_id)
    return SuccessResponse(
        data=RecordingOut.model_validate(result) if result else None,
        msg="查询成功",
    )


@AiCallRouter.get(
    "/records/{callId}/dialogue-segments",
    summary="查询通话对话文本段",
    response_model=ResponseSchema[DialogueSegmentListOut],
    dependencies=[Depends(_require_record_for_current_tenant)],
)
async def list_record_dialogue_segments_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    speaker_type: Annotated[str | None, Query(alias="speakerType")] = None,
    limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
) -> JSONResponse:
    result = await service.list_record_dialogue_segments(
        call_id=call_id,
        speaker_type=speaker_type,
        limit=limit,
    )
    return SuccessResponse(data=DialogueSegmentListOut.model_validate(result), msg="查询成功")


@AiCallRouter.get(
    "/records/{callId}/handoffs",
    summary="查询通话转人工记录",
    response_model=ResponseSchema[HandoffListOut],
    dependencies=[Depends(_require_record_for_current_tenant)],
)
async def list_record_handoffs_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.list_handoffs(call_id)
    return SuccessResponse(data=HandoffListOut.model_validate(result), msg="查询成功")


@AiCallRouter.post(
    "/sessions/{callId}/token",
    summary="重新签发浏览器 Room Token",
    response_model=ResponseSchema[TokenOut],
    dependencies=[Depends(_require_authenticated_session_access)],
)
async def reissue_token_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.reissue_browser_token(call_id)
    return SuccessResponse(data=TokenOut.model_validate(result), msg="签发成功")


@AiCallRouter.get(
    "/sessions/{callId}",
    summary="查询会话状态",
    response_model=ResponseSchema[SessionStatusOut],
    dependencies=[Depends(_require_authenticated_session_access)],
)
async def get_session_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.get_session(call_id)
    return SuccessResponse(data=SessionStatusOut.model_validate(result), msg="查询成功")


@AiCallRouter.get(
    "/sessions/{callId}/events",
    summary="查询会话事件",
    response_model=ResponseSchema[EventListOut],
    dependencies=[Depends(_require_authenticated_session_access)],
)
async def list_events_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    limit: Annotated[int, Query(ge=1, le=1000)] = 200,
    after_event_id: Annotated[str | None, Query(alias="afterEventId")] = None,
) -> JSONResponse:
    result = await service.list_events(
        call_id=call_id,
        limit=limit,
        after_event_id=after_event_id,
    )
    return SuccessResponse(data=EventListOut.model_validate(result), msg="查询成功")


@AiCallRouter.get(
    "/sessions/{callId}/dialogue-preview",
    summary="查询运行态对话文本预览",
    response_model=ResponseSchema[DialogueSegmentListOut],
    dependencies=[Depends(_require_authenticated_session_access)],
)
async def list_dialogue_preview_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.list_dialogue_preview(call_id)
    return SuccessResponse(data=DialogueSegmentListOut.model_validate(result), msg="查询成功")


@AiCallRouter.post(
    "/sessions/{callId}/handoffs",
    summary="创建转人工请求",
    response_model=ResponseSchema[HandoffOut],
    dependencies=[Depends(_require_authenticated_session_access), Depends(_require_legacy_handoff_access)],
)
async def create_handoff_controller(
    call_id: Annotated[str, Path(alias="callId")],
    request: CreateHandoffRequest,
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.create_handoff(
        call_id=call_id,
        source=request.source,
        reason=request.reason,
        request_message=request.request_message,
    )
    return SuccessResponse(data=HandoffOut.model_validate(result), msg="创建成功")


@AiCallRouter.get(
    "/sessions/{callId}/handoff",
    summary="查询当前转人工请求",
    response_model=ResponseSchema[HandoffOut | None],
    dependencies=[Depends(_require_authenticated_session_access)],
)
async def get_current_handoff_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.get_current_handoff(call_id)
    return SuccessResponse(
        data=HandoffOut.model_validate(result) if result else None,
        msg="查询成功",
    )


@AiCallRouter.post(
    "/sessions/{callId}/browser-events",
    summary="上报浏览器侧通话事件",
    response_model=ResponseSchema[EventOut],
    dependencies=[Depends(_require_authenticated_session_access)],
)
async def report_browser_event_controller(
    call_id: Annotated[str, Path(alias="callId")],
    request: BrowserEventReportRequest,
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    result = await service.report_browser_event(
        call_id=call_id,
        event_type=request.type,
        timestamp=request.timestamp,
        payload=request.model_dump(
            by_alias=True,
            exclude={"type", "timestamp"},
            exclude_none=True,
        ),
        tenant_id=tenant_id,
    )
    return SuccessResponse(data=EventOut.model_validate(result), msg="上报成功")


@AiCallRouter.post(
    "/sessions/{callId}/end",
    summary="结束会话",
    response_model=ResponseSchema[EndSessionOut],
    dependencies=[Depends(_require_authenticated_session_access)],
)
async def end_session_controller(
    call_id: Annotated[str, Path(alias="callId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.end_session(call_id)
    return SuccessResponse(data=EndSessionOut.model_validate(result), msg="结束成功")


@AiCallRouter.get(
    "/handoffs/joinable",
    summary="查询可接入转人工请求",
    response_model=ResponseSchema[HandoffListOut],
    dependencies=[Depends(_require_legacy_handoff_access)],
)
async def list_joinable_handoffs_controller(
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
) -> JSONResponse:
    result = await service.list_joinable_handoffs(limit=limit)
    return SuccessResponse(data=HandoffListOut.model_validate(result), msg="查询成功")


@AiCallRouter.get(
    "/handoff-agents/{agentIdentity}",
    summary="查询坐席状态",
    response_model=ResponseSchema[HandoffAgentOut],
    dependencies=[Depends(_require_legacy_handoff_access)],
)
async def get_handoff_agent_controller(
    agent_identity: Annotated[str, Path(alias="agentIdentity")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.get_handoff_agent_status(agent_identity)
    return SuccessResponse(data=HandoffAgentOut.model_validate(result), msg="查询成功")


@AiCallRouter.post(
    "/handoff-agents/{agentIdentity}/status",
    summary="更新坐席状态",
    response_model=ResponseSchema[HandoffAgentOut],
    dependencies=[Depends(_require_legacy_handoff_access)],
)
async def update_handoff_agent_status_controller(
    agent_identity: Annotated[str, Path(alias="agentIdentity")],
    request: HandoffAgentStatusRequest,
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.set_handoff_agent_status(
        human_agent_identity=agent_identity,
        status=request.status,
        skill_group=request.skill_group,
    )
    return SuccessResponse(data=HandoffAgentOut.model_validate(result), msg="保存成功")


@AiCallRouter.post(
    "/handoffs/{handoffId}/accept",
    summary="坐席接管转人工请求",
    response_model=ResponseSchema[AcceptHandoffOut],
    dependencies=[Depends(_require_legacy_handoff_access)],
)
async def accept_handoff_controller(
    handoff_id: Annotated[str, Path(alias="handoffId")],
    request: AcceptHandoffRequest,
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.accept_handoff(
        handoff_id=handoff_id,
        human_agent_identity=request.human_agent_identity,
    )
    return SuccessResponse(data=AcceptHandoffOut.model_validate(result), msg="接管成功")


@AiCallRouter.post(
    "/handoffs/{handoffId}/connected",
    summary="标记坐席已连接",
    response_model=ResponseSchema[HandoffOut],
    dependencies=[Depends(_require_legacy_handoff_access)],
)
async def connect_handoff_controller(
    handoff_id: Annotated[str, Path(alias="handoffId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.mark_handoff_connected(handoff_id)
    return SuccessResponse(data=HandoffOut.model_validate(result), msg="连接成功")


@AiCallRouter.post(
    "/handoffs/{handoffId}/complete",
    summary="完成转人工",
    response_model=ResponseSchema[HandoffOut],
    dependencies=[Depends(_require_legacy_handoff_access)],
)
async def complete_handoff_controller(
    handoff_id: Annotated[str, Path(alias="handoffId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    request: Annotated[FinishHandoffRequest | None, Body()] = None,
) -> JSONResponse:
    result = await service.complete_handoff(
        handoff_id=handoff_id,
        reason=request.reason if request else None,
    )
    return SuccessResponse(data=HandoffOut.model_validate(result), msg="完成成功")


@AiCallRouter.post(
    "/handoffs/{handoffId}/cancel",
    summary="取消转人工",
    response_model=ResponseSchema[HandoffOut | RuntimeHandoffCommandOut],
    dependencies=[Depends(_require_legacy_handoff_access)],
)
async def cancel_handoff_controller(
    handoff_id: Annotated[str, Path(alias="handoffId")],
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    request: Annotated[FinishHandoffRequest | None, Body()] = None,
    idempotency_key: Annotated[
        str | None,
        Header(alias="Idempotency-Key"),
    ] = None,
) -> JSONResponse:
    tenant_id = str(getattr(auth.user, "tenant_id", "") or "").strip()
    if not tenant_id:
        raise HTTPException(status_code=401, detail="租户上下文缺失")
    runtime_control_mode = await auth.db.scalar(
        select(AiCallRecordModel.runtime_control_mode)
        .select_from(AiCallHandoffModel)
        .join(
            AiCallRecordModel,
            (AiCallRecordModel.tenant_id == AiCallHandoffModel.tenant_id)
            & (AiCallRecordModel.call_id == AiCallHandoffModel.call_id),
        )
        .where(
            AiCallHandoffModel.tenant_id == tenant_id,
            AiCallHandoffModel.handoff_id == handoff_id,
        )
    )
    if runtime_control_mode is None:
        raise CustomException(msg="转人工任务不存在", status_code=404)
    if runtime_control_mode == "owner_command_v1":
        normalized_idempotency_key = str(idempotency_key or "").strip()
        if not normalized_idempotency_key:
            raise CustomException(
                msg="Owner 模式取消必须提供 Idempotency-Key",
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                data={"errorCode": "IDEMPOTENCY_KEY_REQUIRED"},
            )
        try:
            decision = await RuntimeHandoffRepository(auth.db).request_cancel(
                HandoffCancelIntent(
                    tenant_id=tenant_id,
                    handoff_id=handoff_id,
                    idempotency_key=normalized_idempotency_key,
                    reason=(request.reason if request and request.reason else "operator_cancelled"),
                )
            )
        except HandoffNotFoundError as exc:
            raise CustomException(msg="转人工任务不存在", status_code=404) from exc
        except HandoffIdempotencyConflictError as exc:
            raise CustomException(
                msg="幂等键已用于其他转人工操作",
                status_code=status.HTTP_409_CONFLICT,
                data={"errorCode": "IDEMPOTENCY_CONFLICT"},
            ) from exc
        except (
            HandoffClaimConflictError,
            HandoffRuntimeModeError,
            HandoffTerminalBarrierError,
        ) as exc:
            raise CustomException(
                msg="当前转人工状态不允许取消",
                status_code=status.HTTP_409_CONFLICT,
                data={"errorCode": "HANDOFF_CANCEL_CONFLICT"},
            ) from exc
        await auth.db.commit()
        return SuccessResponse(
            data=RuntimeHandoffCommandOut(
                handoff_id=decision.handoff_id,
                call_id=decision.call_id,
                handoff_status=decision.handoff_status,
                command_id=str(decision.command_id),
                command_seq=str(decision.command_seq),
                command_status=decision.command_status,
            ),
            msg="CANCEL_HANDOFF 已受理",
            status_code=status.HTTP_202_ACCEPTED,
        )
    result = await service.cancel_handoff(
        handoff_id=handoff_id,
        reason=request.reason if request else None,
    )
    return SuccessResponse(data=HandoffOut.model_validate(result), msg="取消成功")


@AiCallRouter.post(
    "/handoffs/{handoffId}/fail",
    summary="标记转人工失败",
    response_model=ResponseSchema[HandoffOut],
    dependencies=[Depends(_require_legacy_handoff_access)],
)
async def fail_handoff_controller(
    handoff_id: Annotated[str, Path(alias="handoffId")],
    request: FailHandoffRequest,
    service: Annotated[AiCallService, Depends(get_ai_call_service)],
) -> JSONResponse:
    result = await service.fail_handoff(
        handoff_id=handoff_id,
        failure_stage=request.failure_stage,
        failure_message=request.failure_message,
    )
    return SuccessResponse(data=HandoffOut.model_validate(result), msg="标记成功")

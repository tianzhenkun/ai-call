from __future__ import annotations

from os import unlink
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Path, Query
from fastapi.responses import FileResponse, JSONResponse
from sqlalchemy import select
from starlette.background import BackgroundTask

from app.api.v1.ai_call.schema import TokenOut
from app.api.v1.ai_call.service import get_default_ai_call_service
from app.api.v1.system.auth.schema import AuthSchema
from app.common.response import ResponseSchema, SuccessResponse, TableResponse
from app.config.setting import settings
from app.core.database import async_db_session
from app.core.dependencies import (
    get_ai_call_manager,
    get_current_user,
    get_current_user_no_tx,
)
from app.core.exceptions import CustomException
from lingchen_sdk.auth import AssetWritePolicy
from app.services.ai_call.credit_metering import CreditMeteringClient
from app.services.ai_call.livekit_room import LiveKitRoomManager
from app.services.ai_call.runtime_control.bootstrap_service import RuntimeBootstrapService
from app.services.ai_call.runtime_control.runtime_token_service import (
    RuntimeTokenGateError,
    RuntimeTokenGateRepository,
    RuntimeTokenNotFoundError,
    RuntimeTokenService,
)
from app.services.ai_call.session_registry import RUNNING_STATUSES

from .controller import _identity
from .exception_schema import (
    ExceptionBatchOut,
    ExceptionPolicyIn,
    ExceptionPolicyOut,
    ExceptionSummaryOut,
)
from .exception_service import OutboundExceptionService
from .rule_task_model import AiCallOutboundTaskModel
from .rule_task_schema import (
    AcceptedCommandOut,
    CallRuleIn,
    CallRuleMetadataOut,
    CallRuleOut,
    CreateTaskRequest,
    CreateTaskResultOut,
    OutboundTaskOut,
    SingleValidationRequest,
    TaskBillingSummaryOut,
    TaskBrowserTokenOut,
    UpdateTaskScheduleRequest,
)
from .rule_task_service import OutboundRuleTaskService
from .schema import ValidationResultOut
from .service import OutboundValidationService

OutboundRuleTaskRouter = APIRouter(tags=["通用外呼规则与任务"])
_default_service = OutboundRuleTaskService(
    async_db_session,
    credit_metering_client=CreditMeteringClient.from_settings(),
)
_default_exception_service = OutboundExceptionService(
    credit_metering_client=CreditMeteringClient.from_settings(),
)


def get_outbound_rule_task_service() -> OutboundRuleTaskService:
    return _default_service


def get_outbound_exception_service() -> OutboundExceptionService:
    return _default_exception_service


async def _get_owned_task_auth(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
) -> AuthSchema:
    tenant_id, user_id = _identity(auth)
    owner_id = await auth.db.scalar(
        select(AiCallOutboundTaskModel.created_by).where(
            AiCallOutboundTaskModel.tenant_id == tenant_id,
            AiCallOutboundTaskModel.id == task_id,
        )
    )
    if owner_id is None:
        raise CustomException(msg="外呼任务不存在", status_code=404)
    if owner_id != user_id and not auth.is_tenant_scope("reach:task"):
        raise CustomException(msg="外呼任务不存在", status_code=404)
    return auth


async def _get_owned_task_auth_no_tx(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(get_current_user_no_tx)],
) -> AuthSchema:
    tenant_id, user_id = _identity(auth)
    owner_id = await auth.db.scalar(
        select(AiCallOutboundTaskModel.created_by).where(
            AiCallOutboundTaskModel.tenant_id == tenant_id,
            AiCallOutboundTaskModel.id == task_id,
        )
    )
    if owner_id is None:
        raise CustomException(msg="外呼任务不存在", status_code=404)
    if owner_id != user_id and not auth.is_tenant_scope("reach:task"):
        raise CustomException(msg="外呼任务不存在", status_code=404)
    return auth


async def _get_writable_task_auth(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
) -> AuthSchema:
    tenant_id, user_id = _identity(auth)
    owner_id = await auth.db.scalar(
        select(AiCallOutboundTaskModel.created_by).where(
            AiCallOutboundTaskModel.tenant_id == tenant_id,
            AiCallOutboundTaskModel.id == task_id,
        )
    )
    if owner_id is None:
        raise CustomException(msg="外呼任务不存在", status_code=404)
    if owner_id != user_id and not auth.is_tenant_scope("reach:task"):
        raise CustomException(msg="外呼任务不存在", status_code=404)
    auth.assert_writable(
        owner_id,
        policy=AssetWritePolicy.PERSONAL_WORKFLOW,
        resource_code="reach:task",
        action="操作",
        resource_label="外呼任务",
    )
    return auth


async def _get_writable_task_auth_no_tx(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(get_current_user_no_tx)],
) -> AuthSchema:
    tenant_id, user_id = _identity(auth)
    owner_id = await auth.db.scalar(
        select(AiCallOutboundTaskModel.created_by).where(
            AiCallOutboundTaskModel.tenant_id == tenant_id,
            AiCallOutboundTaskModel.id == task_id,
        )
    )
    if owner_id is None:
        raise CustomException(msg="外呼任务不存在", status_code=404)
    if owner_id != user_id and not auth.is_tenant_scope("reach:task"):
        raise CustomException(msg="外呼任务不存在", status_code=404)
    auth.assert_writable(
        owner_id,
        policy=AssetWritePolicy.PERSONAL_WORKFLOW,
        resource_code="reach:task",
        action="操作",
        resource_label="外呼任务",
    )
    return auth


def _require_shared_rule_writer(auth: AuthSchema, *, action: str = "修改") -> None:
    if not settings.JWT_ENABLE:
        return
    if auth.is_tenant_admin:
        return
    raise CustomException(
        msg=f"仅企业管理员可{action}外呼规则与异常策略",
        code=10403,
        status_code=403,
    )


@OutboundRuleTaskRouter.get(
    "/outbound-exceptions/summary",
    summary="查询异常呼叫处理摘要",
    response_model=ResponseSchema[ExceptionSummaryOut],
)
async def get_exception_summary_controller(
    auth: Annotated[AuthSchema, Depends(get_ai_call_manager)],
    service: Annotated[
        OutboundExceptionService,
        Depends(get_outbound_exception_service),
    ],
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    result = await service.get_summary(auth.db, tenant_id, user_id)
    await auth.db.commit()
    return SuccessResponse(data=result, msg="查询成功")


@OutboundRuleTaskRouter.get(
    "/outbound-exceptions",
    summary="分页查询异常呼叫号码",
)
async def list_exception_targets_controller(
    auth: Annotated[AuthSchema, Depends(get_ai_call_manager)],
    service: Annotated[
        OutboundExceptionService,
        Depends(get_outbound_exception_service),
    ],
    category: Annotated[str, Query()],
    target_status: Annotated[str | None, Query(alias="status")] = None,
    keyword: Annotated[str | None, Query()] = None,
    page_num: Annotated[int, Query(alias="pageNum", ge=1)] = 1,
    page_size: Annotated[int, Query(alias="pageSize", ge=1, le=200)] = 20,
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    rows, total = await service.list_targets(
        auth.db,
        tenant_id,
        user_id,
        category=category,
        target_status=target_status,
        keyword=keyword,
        page_num=page_num,
        page_size=page_size,
    )
    await auth.db.commit()
    return TableResponse(rows=rows, total=total, msg="查询成功")


@OutboundRuleTaskRouter.put(
    "/outbound-exceptions/{category}/policy",
    summary="修改异常补呼策略",
    response_model=ResponseSchema[ExceptionPolicyOut],
)
async def update_exception_policy_controller(
    category: Annotated[str, Path()],
    request: ExceptionPolicyIn,
    auth: Annotated[AuthSchema, Depends(get_ai_call_manager)],
    service: Annotated[
        OutboundExceptionService,
        Depends(get_outbound_exception_service),
    ],
) -> JSONResponse:
    _require_shared_rule_writer(auth, action="修改")
    tenant_id, user_id = _identity(auth)
    result = await service.update_policy(auth.db, tenant_id, user_id, category, request)
    await auth.db.commit()
    return SuccessResponse(data=result, msg="保存成功")


@OutboundRuleTaskRouter.post(
    "/outbound-exceptions/{category}/retry-batches",
    summary="启动异常号码重新外呼批次",
    response_model=ResponseSchema[ExceptionBatchOut],
)
async def start_exception_batch_controller(
    category: Annotated[str, Path()],
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    auth: Annotated[AuthSchema, Depends(get_ai_call_manager)],
    service: Annotated[
        OutboundExceptionService,
        Depends(get_outbound_exception_service),
    ],
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    result = await service.start_batch(
        auth.db,
        tenant_id,
        user_id,
        auth.user.nick_name if auth.user else None,
        category,
        idempotency_key,
    )
    await auth.db.commit()
    return SuccessResponse(data=result, msg="重新外呼批次已启动")


@OutboundRuleTaskRouter.get(
    "/outbound-exceptions/export",
    summary="下载异常呼叫号码",
)
async def export_exception_targets_controller(
    auth: Annotated[AuthSchema, Depends(get_ai_call_manager)],
    service: Annotated[
        OutboundExceptionService,
        Depends(get_outbound_exception_service),
    ],
    category: Annotated[str, Query()],
) -> FileResponse:
    tenant_id, user_id = _identity(auth)
    path = await service.export_targets(auth.db, tenant_id, user_id, category)
    await auth.db.commit()
    return FileResponse(
        path,
        filename=f"exception-{category}.xlsx",
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        background=BackgroundTask(unlink, path),
    )


@OutboundRuleTaskRouter.post(
    "/outbound-exceptions/retry-batches/{batch_id}/resume",
    summary="继续原异常号码补呼批次",
    response_model=ResponseSchema[ExceptionBatchOut],
)
async def resume_exception_batch_controller(
    batch_id: Annotated[int, Path()],
    auth: Annotated[AuthSchema, Depends(get_current_user_no_tx)],
    service: Annotated[OutboundExceptionService, Depends(get_outbound_exception_service)],
) -> JSONResponse:
    if settings.JWT_ENABLE and not ((auth.user and auth.user.is_superuser) or auth.is_tenant_admin):
        allowed = {"ai_call:agent:manage", "ai_call:agent:tenant_manage", "*:*:*"}
        if auth.permissions.isdisjoint(allowed):
            raise CustomException(msg="无权限操作", code=10403, status_code=403)
    tenant_id, user_id = _identity(auth)
    result = await service.resume_batch(auth.db, tenant_id, batch_id, user_id=user_id)
    await auth.db.commit()
    return SuccessResponse(data=result, msg="继续本批请求已受理")


@OutboundRuleTaskRouter.get(
    "/outbound-rules/meta",
    summary="查询呼叫规则元数据",
    response_model=ResponseSchema[CallRuleMetadataOut],
)
async def get_rule_metadata_controller(
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    _identity(auth)
    return SuccessResponse(data=service.metadata_out(), msg="查询成功")


@OutboundRuleTaskRouter.get(
    "/outbound-rules",
    summary="分页查询呼叫规则",
)
async def list_rules_controller(
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
    page_num: Annotated[int, Query(alias="pageNum", ge=1)] = 1,
    page_size: Annotated[int, Query(alias="pageSize", ge=1, le=200)] = 20,
    rule_name: Annotated[str | None, Query(alias="ruleName")] = None,
    enabled: Annotated[bool | None, Query()] = None,
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    rows, total = await service.list_rules(
        auth.db,
        tenant_id,
        user_id=user_id,
        page_num=page_num,
        page_size=page_size,
        rule_name=rule_name,
        enabled=enabled,
    )
    await auth.db.commit()
    return TableResponse(rows=rows, total=total, msg="查询成功")


@OutboundRuleTaskRouter.post(
    "/outbound-rules",
    summary="创建呼叫规则",
    response_model=ResponseSchema[CallRuleOut],
)
async def create_rule_controller(
    request: CallRuleIn,
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    _require_shared_rule_writer(auth, action="创建")
    tenant_id, user_id = _identity(auth)
    rule = await service.create_rule(auth.db, tenant_id, user_id, request)
    await auth.db.commit()
    return SuccessResponse(data=service.rule_out(rule), msg="创建成功")


@OutboundRuleTaskRouter.put(
    "/outbound-rules/{rule_id}",
    summary="修改呼叫规则",
    response_model=ResponseSchema[CallRuleOut],
)
async def update_rule_controller(
    rule_id: Annotated[int, Path(gt=0)],
    request: CallRuleIn,
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    _require_shared_rule_writer(auth, action="修改")
    tenant_id, user_id = _identity(auth)
    rule = await service.update_rule(auth.db, tenant_id, user_id, rule_id, request)
    await auth.db.commit()
    return SuccessResponse(data=service.rule_out(rule), msg="修改成功")


@OutboundRuleTaskRouter.delete(
    "/outbound-rules/{rule_id}",
    summary="软删除呼叫规则",
)
async def delete_rule_controller(
    rule_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    _require_shared_rule_writer(auth, action="删除")
    tenant_id, user_id = _identity(auth)
    await service.delete_rule(auth.db, tenant_id, user_id, rule_id)
    await auth.db.commit()
    return SuccessResponse(msg="删除成功")


@OutboundRuleTaskRouter.post(
    "/outbound-validations/single",
    summary="校验单号码外呼配置",
    response_model=ResponseSchema[ValidationResultOut],
)
async def create_single_validation_controller(
    request: SingleValidationRequest,
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    validation = await service.validate_single(auth.db, tenant_id, user_id, request)
    await auth.db.commit()
    return SuccessResponse(
        data=OutboundValidationService.result_out(validation),
        msg="校验通过",
    )


@OutboundRuleTaskRouter.get(
    "/outbound-tasks",
    summary="分页查询正式外呼任务",
)
async def list_tasks_controller(
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
    page_num: Annotated[int, Query(alias="pageNum", ge=1)] = 1,
    page_size: Annotated[int, Query(alias="pageSize", ge=1, le=200)] = 20,
    task_name: Annotated[str | None, Query(alias="taskName")] = None,
    task_status: Annotated[str | None, Query(alias="status")] = None,
    begin_time: Annotated[str | None, Query(alias="beginTime")] = None,
    end_time: Annotated[str | None, Query(alias="endTime")] = None,
    scene_code: Annotated[str | None, Query(alias="sceneCode")] = None,
    owner_user_id: Annotated[int | None, Query(alias="ownerUserId", gt=0)] = None,
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    effective_user_id: int | None
    if auth.is_tenant_scope("reach:task"):
        effective_user_id = owner_user_id
    else:
        if owner_user_id is not None and owner_user_id != user_id:
            return TableResponse(rows=[], total=0, msg="查询成功")
        effective_user_id = user_id
    rows, total = await service.list_tasks(
        auth.db,
        tenant_id,
        user_id=effective_user_id,
        page_num=page_num,
        page_size=page_size,
        task_name=task_name,
        task_status=task_status,
        begin_time=begin_time,
        end_time=end_time,
        scene_code=scene_code,
    )
    return TableResponse(rows=rows, total=total, msg="查询成功")


@OutboundRuleTaskRouter.post(
    "/outbound-tasks",
    summary="由校验结果创建正式外呼任务",
    response_model=ResponseSchema[CreateTaskResultOut],
)
async def create_task_controller(
    request: CreateTaskRequest,
    auth: Annotated[AuthSchema, Depends(get_current_user_no_tx)],
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    tenant_id, user_id = _identity(auth)
    user_name = auth.user.nick_name if auth.user else None
    billing_owner = auth.billing_owner
    knowledge_tenant_shared = bool(
        auth.data_view is not None
        and auth.is_tenant_scope("reach:knowledge", respect_global_self_view=False)
    )
    task, _ = await service.create_task(
        auth.db,
        tenant_id,
        user_id,
        user_name,
        idempotency_key,
        request,
        billing_owner_type=billing_owner.owner_type,
        billing_owner_id=billing_owner.owner_id,
        knowledge_tenant_shared=knowledge_tenant_shared,
    )
    await auth.db.commit()
    return SuccessResponse(
        data=CreateTaskResultOut(task_id=str(task.id)),
        msg="任务已创建",
    )


@OutboundRuleTaskRouter.get(
    "/outbound-tasks/{task_id}",
    summary="查询正式外呼任务详情",
    response_model=ResponseSchema[OutboundTaskOut],
)
async def get_task_controller(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(_get_owned_task_auth)],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    return SuccessResponse(
        data=await service.get_task(auth.db, tenant_id, task_id),
        msg="查询成功",
    )


@OutboundRuleTaskRouter.get(
    "/outbound-tasks/{task_id}/billing",
    summary="查询任务已确认费用与待核实通话数",
    response_model=ResponseSchema[TaskBillingSummaryOut],
)
async def get_task_billing_controller(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(_get_owned_task_auth_no_tx)],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    return SuccessResponse(
        data=await service.get_task_billing(auth.db, tenant_id, task_id),
        msg="查询成功",
    )


@OutboundRuleTaskRouter.post(
    "/outbound-tasks/{task_id}/calls/{call_id}/token",
    summary="签发任务浏览器接听凭证",
    response_model=ResponseSchema[TaskBrowserTokenOut],
)
async def create_task_browser_token_controller(
    task_id: Annotated[int, Path(gt=0)],
    call_id: str,
    auth: Annotated[AuthSchema, Depends(_get_writable_task_auth)],
    service: Annotated[OutboundRuleTaskService, Depends(get_outbound_rule_task_service)],
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    record = await service.get_browser_call(auth.db, tenant_id, task_id, call_id)
    mode = record.runtime_control_mode
    if mode == "legacy_local":
        if record.status not in RUNNING_STATUSES or record.terminal_requested_at is not None:
            raise CustomException(msg="通话尚未就绪或已经结束", status_code=409,
                                  data={"errorCode": "CALL_NOT_READY"})
        legacy = get_default_ai_call_service(auth.db)
        session = await legacy.get_session(call_id)
        token = await legacy.reissue_browser_token(call_id)
        model = session.effective_config.model
    elif mode == "owner_command_v1":
        if not (settings.LIVEKIT_URL and settings.LIVEKIT_API_KEY and settings.LIVEKIT_API_SECRET
                and settings.LIVEKIT_BROWSER_TOKEN_TTL_SECONDS > 0):
            raise CustomException(msg="LiveKit Token 签名配置不可用", status_code=503,
                                  data={"errorCode": "TOKEN_SIGNER_UNAVAILABLE"})
        try:
            token = await RuntimeTokenService(
                repository=RuntimeTokenGateRepository(auth.db),
                room_manager=LiveKitRoomManager(
                    settings.LIVEKIT_URL, settings.LIVEKIT_API_KEY, settings.LIVEKIT_API_SECRET,
                    settings.LIVEKIT_BROWSER_TOKEN_TTL_SECONDS,
                    browser_livekit_url=settings.LIVEKIT_BROWSER_URL,
                ),
            ).issue_browser_token(tenant_id=tenant_id, call_id=call_id)
        except (RuntimeTokenNotFoundError, RuntimeTokenGateError) as exc:
            raise CustomException(msg=str(exc), status_code=404 if isinstance(exc, RuntimeTokenNotFoundError) else 409,
                                  data={"errorCode": exc.error_code}) from exc
        bootstrap = await RuntimeBootstrapService(auth.db).get(tenant_id=tenant_id, call_id=call_id)
        model = bootstrap.model
    else:
        raise CustomException(msg="通话运行模式不支持浏览器接听", status_code=409)
    return SuccessResponse(data=TaskBrowserTokenOut(
        **TokenOut.model_validate(token).model_dump(), model=model, runtime_control_mode=mode,
    ), msg="浏览器接听凭证已签发")


@OutboundRuleTaskRouter.put(
    "/outbound-tasks/{task_id}/schedule",
    summary="修改待执行任务名称和计划时间",
    response_model=ResponseSchema[AcceptedCommandOut],
)
async def update_task_schedule_controller(
    task_id: Annotated[int, Path(gt=0)],
    request: UpdateTaskScheduleRequest,
    auth: Annotated[AuthSchema, Depends(_get_writable_task_auth)],
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    _ = idempotency_key
    tenant_id, _ = _identity(auth)
    result = await service.update_schedule(auth.db, tenant_id, task_id, request)
    await auth.db.commit()
    return SuccessResponse(data=result, msg="修改成功")


async def _run_task_action(
    task_id: Annotated[int, Path(gt=0)],
    action: str,
    auth: Annotated[AuthSchema, Depends(get_current_user)],
    idempotency_key: str,
    service: OutboundRuleTaskService,
) -> JSONResponse:
    _ = idempotency_key
    tenant_id, _ = _identity(auth)
    result = await service.run_action(auth.db, tenant_id, task_id, action)
    await auth.db.commit()
    return SuccessResponse(data=result, msg="操作成功")


@OutboundRuleTaskRouter.post(
    "/outbound-tasks/{task_id}/pause",
    summary="暂停运行中的外呼任务",
    response_model=ResponseSchema[AcceptedCommandOut],
)
async def pause_task_controller(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(_get_writable_task_auth)],
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    return await _run_task_action(task_id, "pause", auth, idempotency_key, service)


@OutboundRuleTaskRouter.post(
    "/outbound-tasks/{task_id}/resume",
    summary="恢复暂停的外呼任务",
    response_model=ResponseSchema[AcceptedCommandOut],
)
async def resume_task_controller(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(_get_writable_task_auth_no_tx)],
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    return await _run_task_action(task_id, "resume", auth, idempotency_key, service)


@OutboundRuleTaskRouter.post(
    "/outbound-tasks/{task_id}/stop",
    summary="停止运行中或暂停的外呼任务",
    response_model=ResponseSchema[AcceptedCommandOut],
)
async def stop_task_controller(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(_get_writable_task_auth)],
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    return await _run_task_action(task_id, "stop", auth, idempotency_key, service)


@OutboundRuleTaskRouter.post(
    "/outbound-tasks/{task_id}/cancel",
    summary="取消待执行的外呼任务",
    response_model=ResponseSchema[AcceptedCommandOut],
)
async def cancel_task_controller(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(_get_writable_task_auth)],
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
) -> JSONResponse:
    return await _run_task_action(task_id, "cancel", auth, idempotency_key, service)


@OutboundRuleTaskRouter.get(
    "/outbound-tasks/{task_id}/targets",
    summary="分页查询正式外呼任务对象",
)
async def list_task_targets_controller(
    task_id: Annotated[int, Path(gt=0)],
    auth: Annotated[AuthSchema, Depends(_get_owned_task_auth)],
    service: Annotated[
        OutboundRuleTaskService,
        Depends(get_outbound_rule_task_service),
    ],
    page_num: Annotated[int, Query(alias="pageNum", ge=1)] = 1,
    page_size: Annotated[int, Query(alias="pageSize", ge=1, le=200)] = 20,
    phone_number: Annotated[str | None, Query(alias="phoneNumber")] = None,
    customer_name: Annotated[str | None, Query(alias="customerName")] = None,
    target_status: Annotated[str | None, Query(alias="status")] = None,
) -> JSONResponse:
    tenant_id, _ = _identity(auth)
    rows, total = await service.list_targets(
        auth.db,
        tenant_id,
        task_id,
        page_num=page_num,
        page_size=page_size,
        phone_number=phone_number,
        customer_name=customer_name,
        target_status=target_status,
    )
    return TableResponse(rows=rows, total=total, msg="查询成功")

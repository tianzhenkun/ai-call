from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from fastapi import status
from sqlalchemy import and_, case, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.v1.ai_call.call_outcome_query import business_call_result_expression
from app.api.v1.ai_call.model import (
    AiCallPromptProfileModel,
    AiCallPromptProfileVersionModel,
    AiCallRecordModel,
    AiCallSemanticAnalysisModel,
    AiCallVoiceProfileModel,
)
from app.api.v1.ai_call.voice.model import AiCallTenantVoiceProfileModel
from app.config.setting import settings
from app.core.exceptions import CustomException
from app.services.ai_call.call_outcome import business_call_result, detect_answer_type
from app.services.ai_call.credit_metering import (
    CreditMeteringClient,
    CreditMeteringRejected,
    CreditMeteringUnavailable,
    prepare_outbound_credit_resume,
    require_credit_eligible_for_request,
)
from app.services.ai_call.livekit_sip import (
    SipOutboundConfig,
    validate_sip_outbound_preflight,
)
from app.services.ai_call.prompt_variables import check_params, profile_keys
from app.services.ai_call.realtime_model import REACH_REALTIME_MODEL, validate_realtime_model
from app.services.ai_call.sqlite_serialization import begin_sqlite_immediate_write
from app.services.ai_call.task_billing import query_task_billing
from app.utils.id_util import generate_snowflake_id

from .attempt_projection import complete_exception_batch_if_done, refresh_task_counters
from .model import AiCallOutboundValidationModel, AiCallOutboundValidationRowModel
from .rule_task_model import (
    AiCallOutboundAttemptModel,
    AiCallOutboundExceptionBatchModel,
    AiCallOutboundRuleModel,
    AiCallOutboundTargetModel,
    AiCallOutboundTaskModel,
)
from .rule_task_schema import (
    MAX_RETRY_COUNT,
    AcceptedCommandOut,
    CallRuleIn,
    CallRuleMetadataOut,
    CallRuleOut,
    CreateTaskRequest,
    OutboundTargetOut,
    OutboundTaskLineSnapshotOut,
    OutboundTaskOut,
    RetryableResultMeta,
    SingleValidationRequest,
    TaskBillingSummaryOut,
    UpdateTaskScheduleRequest,
)
from .service import PHONE_PATTERN
from .sip_line_model import AiCallSipLineModel
from .sip_line_schema import SipLineSnapshot
from .sip_line_service import SipLineService

DEFAULT_TARGET_COPY_BATCH_SIZE = 500
MAX_FROZEN_KNOWLEDGE_CHUNKS = 500


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _mask_phone_number(phone_number: str | None) -> str | None:
    if phone_number is None:
        return None
    digits = "".join(character for character in phone_number if character.isdigit())
    if len(digits) <= 7:
        return "***"
    return f"{digits[:3]}****{digits[-4:]}"


class OutboundRuleTaskService:
    """呼叫规则、单号校验和正式任务持久化。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        target_copy_batch_size: int = DEFAULT_TARGET_COPY_BATCH_SIZE,
        line_service: SipLineService | None = None,
        credit_metering_client: CreditMeteringClient | None = None,
    ) -> None:
        self.session_factory = session_factory
        self.target_copy_batch_size = max(1, target_copy_batch_size)
        self.line_service = line_service or SipLineService()
        self.credit_metering_client = credit_metering_client

    @staticmethod
    def metadata_out() -> CallRuleMetadataOut:
        return CallRuleMetadataOut(
            max_retry_count=MAX_RETRY_COUNT,
            retryable_results=[
                RetryableResultMeta(value="no_answer", label="未接通"),
                RetryableResultMeta(value="busy", label="忙线"),
                RetryableResultMeta(value="rejected", label="拒接"),
            ],
        )

    async def ensure_default_rule(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
    ) -> AiCallOutboundRuleModel:
        existing = await db.scalar(
            select(AiCallOutboundRuleModel)
            .where(
                AiCallOutboundRuleModel.tenant_id == tenant_id,
                AiCallOutboundRuleModel.rule_name == "工作日规则",
            )
            .order_by(AiCallOutboundRuleModel.created_at, AiCallOutboundRuleModel.id)
            .limit(1)
        )
        if existing is not None:
            return existing
        return await self.create_rule(
            db,
            tenant_id,
            user_id,
            CallRuleIn(
                rule_name="工作日规则",
                enabled=True,
                call_windows=[
                    {"startTime": "09:00", "endTime": "12:00"},
                    {"startTime": "14:00", "endTime": "18:00"},
                ],
                retry_count=2,
                retry_intervals_minutes=[30, 60],
                retryable_results=["no_answer", "busy"],
            ),
        )

    async def list_rules(
        self,
        db: AsyncSession,
        tenant_id: str,
        *,
        user_id: int,
        page_num: int,
        page_size: int,
        rule_name: str | None,
        enabled: bool | None,
    ) -> tuple[list[CallRuleOut], int]:
        await self.ensure_default_rule(db, tenant_id, user_id)
        conditions = [
            AiCallOutboundRuleModel.tenant_id == tenant_id,
            AiCallOutboundRuleModel.deleted.is_(False),
        ]
        if rule_name and rule_name.strip():
            conditions.append(AiCallOutboundRuleModel.rule_name.contains(rule_name.strip()))
        if enabled is not None:
            conditions.append(AiCallOutboundRuleModel.enabled.is_(enabled))
        total = int(
            await db.scalar(select(func.count(AiCallOutboundRuleModel.id)).where(*conditions)) or 0
        )
        rules = (
            await db.scalars(
                select(AiCallOutboundRuleModel)
                .where(*conditions)
                .order_by(AiCallOutboundRuleModel.updated_at.desc())
                .offset((page_num - 1) * page_size)
                .limit(page_size)
            )
        ).all()
        return [self.rule_out(rule) for rule in rules], total

    async def create_rule(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        request: CallRuleIn,
    ) -> AiCallOutboundRuleModel:
        duplicate = await db.scalar(
            select(AiCallOutboundRuleModel.id).where(
                AiCallOutboundRuleModel.tenant_id == tenant_id,
                AiCallOutboundRuleModel.rule_name == request.rule_name,
            )
        )
        if duplicate is not None:
            raise CustomException(
                msg="同名呼叫规则已存在",
                status_code=status.HTTP_409_CONFLICT,
            )
        now = _now()
        rule = AiCallOutboundRuleModel(
            id=generate_snowflake_id(),
            tenant_id=tenant_id,
            rule_name=request.rule_name,
            enabled=request.enabled,
            call_windows_json=_json([
                window.model_dump(mode="json", by_alias=True) for window in request.call_windows
            ]),
            retry_count=request.retry_count,
            retry_intervals_json=_json(request.retry_intervals_minutes),
            retryable_results_json=_json(request.retryable_results),
            deleted=False,
            deleted_at=None,
            created_by=user_id,
            updated_by=user_id,
            created_at=now,
            updated_at=now,
        )
        db.add(rule)
        await db.flush()
        return rule

    async def update_rule(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        rule_id: int,
        request: CallRuleIn,
    ) -> AiCallOutboundRuleModel:
        rule = await self._get_rule(db, tenant_id, rule_id)
        duplicate = await db.scalar(
            select(AiCallOutboundRuleModel.id).where(
                AiCallOutboundRuleModel.tenant_id == tenant_id,
                AiCallOutboundRuleModel.rule_name == request.rule_name,
                AiCallOutboundRuleModel.id != rule_id,
            )
        )
        if duplicate is not None:
            raise CustomException(
                msg="同名呼叫规则已存在",
                status_code=status.HTTP_409_CONFLICT,
            )
        rule.rule_name = request.rule_name
        rule.enabled = request.enabled
        rule.call_windows_json = _json([
            window.model_dump(mode="json", by_alias=True) for window in request.call_windows
        ])
        rule.retry_count = request.retry_count
        rule.retry_intervals_json = _json(request.retry_intervals_minutes)
        rule.retryable_results_json = _json(request.retryable_results)
        rule.updated_by = user_id
        rule.updated_at = _now()
        await db.flush()
        return rule

    async def delete_rule(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        rule_id: int,
    ) -> None:
        rule = await self._get_rule(db, tenant_id, rule_id)
        now = _now()
        rule.deleted = True
        rule.deleted_at = now
        rule.updated_by = user_id
        rule.updated_at = now
        await db.flush()

    async def validate_single(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        request: SingleValidationRequest,
    ) -> AiCallOutboundValidationModel:
        if request.answer_mode == "linphone" and (
            not request.phone_number or not PHONE_PATTERN.fullmatch(request.phone_number)
        ):
            raise CustomException(
                msg="手机号格式错误",
                status_code=status.HTTP_400_BAD_REQUEST,
            )
        _, prompt, _ = await self._resolve_references(db, tenant_id, request, user_id=user_id)
        keys = profile_keys(prompt)
        params = {key: value.strip() for key, value in request.business_params.items()}
        allowed = keys - {"customerName"}
        if request.answer_mode == "linphone":
            allowed.discard("phone")
        if params.keys() - allowed:
            raise CustomException(msg="存在场景未引用或与系统字段重复的变量，请重新选择提示词", status_code=400)
        if request.customer_name:
            params["customerName"] = request.customer_name
        if "phone" in keys and request.answer_mode == "linphone":
            params["phone"] = request.phone_number
        missing = sorted(key for key in keys if not params.get(key))
        if missing:
            labels = {item["key"]: item["label"] for item in self._load_list(prompt.variables_json)}
            raise CustomException(
                msg="请填写变量：" + "、".join(labels.get(key, key) for key in missing), status_code=400,
            )
        check_params(params)
        line = (
            await self.line_service.resolve_default(db, tenant_id)
            if request.answer_mode == "linphone"
            else None
        )
        if line is not None:
            self._ensure_sip_target_allowed(
                self.line_service.to_sip_config(line),
                request.phone_number or "",
            )
        now = _now()
        validation = AiCallOutboundValidationModel(
            id=generate_snowflake_id(),
            tenant_id=tenant_id,
            status="PASSED",
            processing_stage="COMPLETED",
            original_filename="single",
            temp_file_path=None,
            file_size=0,
            task_config_json=_json(request.config_dict()),
            line_id=line.id if line is not None else None,
            line_snapshot_json=(
                self.line_service.snapshot_json(line) if line is not None else None
            ),
            valid_target_count=1,
            issue_count=0,
            issue_stats_json="{}",
            error_message=None,
            retryable=False,
            retry_count=0,
            created_by=user_id,
            created_at=now,
            updated_at=now,
            finished_at=now,
        )
        row = AiCallOutboundValidationRowModel(
            id=generate_snowflake_id(),
            tenant_id=tenant_id,
            validation_id=validation.id,
            row_number=1,
            phone_number=request.phone_number,
            customer_name=request.customer_name,
            business_params_json=_json(params),
            normalized_phone=request.phone_number,
            is_valid=True,
            reasons_json=None,
            duplicate_row_number=None,
            created_at=now,
        )
        db.add_all([validation, row])
        await db.flush()
        return validation

    async def create_task(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        user_name: str | None,
        idempotency_key: str,
        request: CreateTaskRequest,
        *,
        billing_owner_type: str = "USER",
        billing_owner_id: str | None = None,
        knowledge_tenant_shared: bool = False,
    ) -> tuple[AiCallOutboundTaskModel, bool]:
        key = idempotency_key.strip()
        if not key or len(key) > 128:
            raise CustomException(
                msg="Idempotency-Key 不合法",
                status_code=status.HTTP_400_BAD_REQUEST,
            )
        normalized_owner_type = (billing_owner_type or "USER").strip().upper()
        if normalized_owner_type not in {"USER", "TENANT"}:
            normalized_owner_type = "USER"
        resolved_billing_owner_id = (
            str(billing_owner_id).strip()
            if billing_owner_id and str(billing_owner_id).strip()
            else (tenant_id if normalized_owner_type == "TENANT" else str(user_id))
        )
        validation_id = self._business_id(request.validation_id, "validationId")
        fingerprint = self._fingerprint(request)
        existing = await db.scalar(
            select(AiCallOutboundTaskModel).where(
                AiCallOutboundTaskModel.tenant_id == tenant_id,
                AiCallOutboundTaskModel.idempotency_key == key,
            )
        )
        if existing is not None:
            if (
                existing.created_by != user_id
                or existing.validation_id != validation_id
                or existing.request_fingerprint != fingerprint
            ):
                raise CustomException(
                    msg="幂等键已用于其他任务请求",
                    status_code=status.HTTP_409_CONFLICT,
                )
            return existing, False

        # 释放前序只读事务，确保外部 HTTP 计费准入检查与 SQLite IMMEDIATE 写事务均不持锁跨 I/O
        if db.in_transaction():
            await db.rollback()
        if request.answer_mode == "linphone" and self.credit_metering_client is not None:
            await require_credit_eligible_for_request(
                self.credit_metering_client,
                tenant_id=tenant_id,
                owner_id=resolved_billing_owner_id,
                owner_type=normalized_owner_type,
            )
        await begin_sqlite_immediate_write(db)

        validation = await db.scalar(
            select(AiCallOutboundValidationModel).where(
                AiCallOutboundValidationModel.tenant_id == tenant_id,
                AiCallOutboundValidationModel.id == validation_id,
                AiCallOutboundValidationModel.created_by == user_id,
            )
        )
        if validation is None:
            raise CustomException(
                msg="校验结果不存在",
                status_code=status.HTTP_404_NOT_FOUND,
            )
        if validation.status != "PASSED":
            raise CustomException(
                msg="只有 PASSED 校验结果可以创建任务",
                status_code=status.HTTP_409_CONFLICT,
            )
        line = None
        line_snapshot = None
        sip_config = None
        if request.answer_mode == "linphone":
            line, line_snapshot = await self._resolve_validation_line(
                db,
                tenant_id,
                validation,
            )
            sip_config = self.line_service.to_sip_config(line_snapshot)
        validation_config = self._load_object(validation.task_config_json)
        request_config = request.config_dict()
        if validation_config != request_config:
            raise CustomException(
                msg="任务参数与校验固化配置不一致",
                status_code=status.HTTP_409_CONFLICT,
            )
        rule, prompt, voice = await self._resolve_references(
            db,
            tenant_id,
            request,
            user_id=user_id,
            lock_tenant_voice=True,
        )
        now = _now()
        scheduled_at = (
            self._parse_datetime(request.scheduled_at)
            if request.execution_mode == "scheduled"
            else None
        )
        prompt_version = None
        if prompt.current_version_id is not None:
            prompt_version = await db.scalar(
                select(AiCallPromptProfileVersionModel).where(
                    AiCallPromptProfileVersionModel.id == prompt.current_version_id,
                    AiCallPromptProfileVersionModel.tenant_id == tenant_id,
                    AiCallPromptProfileVersionModel.profile_id == prompt.id,
                    AiCallPromptProfileVersionModel.deleted_at.is_(None),
                )
            )
        knowledge_snapshot = await self._freeze_knowledge(
            db,
            tenant_id=tenant_id,
            user_id=user_id,
            prompt_profile_id=prompt.id,
            frozen_at=now,
            tenant_shared=knowledge_tenant_shared,
        )
        snapshot = {
            "request": {**request_config, "model": voice.target_model},
            "prompt": {
                "id": str(prompt.id),
                "sceneCode": prompt.scene_code,
                "name": prompt.name,
                "providerKey": prompt.provider_key,
                "promptText": prompt.prompt_text,
                "openingMessage": prompt.opening_message,
                "openingBargeInEnabled": prompt.opening_barge_in_enabled,
                "productInfo": prompt.product_info,
                "variables": self._load_list(prompt.variables_json),
                "versionId": str(prompt_version.id) if prompt_version is not None else None,
                "versionNo": prompt_version.version_no if prompt_version is not None else None,
                "configRevision": prompt.edit_revision,
                "contentHash": hashlib.sha256(json.dumps({
                    "promptText": prompt.prompt_text, "openingMessage": prompt.opening_message,
                    "openingBargeInEnabled": prompt.opening_barge_in_enabled,
                    "productInfo": prompt.product_info, "variables": self._load_list(prompt.variables_json),
                }, ensure_ascii=False, sort_keys=True).encode()).hexdigest(),
            },
            "voice": {
                "scope": (
                    "TENANT" if isinstance(voice, AiCallTenantVoiceProfileModel) else "BUILTIN"
                ),
                "profileId": str(voice.id),
                "voice": voice.voice,
                "voiceName": voice.display_name,
                "voiceType": voice.voice_type,
                "targetModel": voice.target_model,
                "speakingStyle": (
                    voice.speaking_style if isinstance(voice, AiCallTenantVoiceProfileModel) else "natural"
                ),
            },
            "rule": self.rule_out(rule).model_dump(mode="json", by_alias=True),
            "knowledge": knowledge_snapshot,
        }
        if line_snapshot is not None:
            snapshot["sipLine"] = line_snapshot.model_dump(mode="json", by_alias=True)
        task = AiCallOutboundTaskModel(
            id=generate_snowflake_id(),
            tenant_id=tenant_id,
            validation_id=validation_id,
            idempotency_key=key,
            request_fingerprint=fingerprint,
            task_name=request.task_name,
            task_mode=request.task_mode,
            answer_mode=request.answer_mode,
            status="SCHEDULED",
            total_targets=0,
            completed_targets=0,
            connected_targets=0,
            failed_targets=0,
            execution_mode=request.execution_mode,
            scheduled_at=scheduled_at,
            started_at=None,
            ended_at=None,
            prompt_profile_id=str(prompt.id),
            prompt_name=prompt.name,
            scene_code=prompt.scene_code,
            voice=voice.voice,
            voice_name=voice.display_name,
            voice_type=voice.voice_type,
            voice_target_model=voice.target_model,
            rule_id=rule.id,
            rule_name=rule.rule_name,
            rule_summary=self._rule_summary(rule),
            line_id=line.id if line is not None else None,
            line_name=line.line_name if line is not None else None,
            config_snapshot_json=_json(snapshot),
            error_message=None,
            created_by=user_id,
            created_by_name=user_name,
            billing_owner_type=normalized_owner_type,
            billing_owner_id=resolved_billing_owner_id,
            created_at=now,
            updated_at=now,
        )
        db.add(task)
        await db.flush()
        task.total_targets = await self._copy_targets(
            db,
            tenant_id=tenant_id,
            validation_id=validation_id,
            task_id=task.id,
            required_keys=profile_keys(prompt),
            sip_config=sip_config,
        )
        if task.total_targets != validation.valid_target_count:
            raise CustomException(
                msg="有效名单数量发生变化，请重新校验",
                status_code=status.HTTP_409_CONFLICT,
            )
        await db.flush()
        return task, True

    @staticmethod
    async def _freeze_knowledge(
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        prompt_profile_id: int,
        frozen_at: datetime,
        tenant_shared: bool = False,
    ) -> dict[str, object]:
        from app.services.ai_call.knowledge import (
            RETRIEVER_VERSION,
            knowledge_version_snapshot_hash,
            load_current_ready_knowledge_versions,
        )
        from app.services.ai_call.session_registry import SPOKEN_VERSION
        from app.services.ai_call.knowledge_spoken import indexed_products

        versions = await load_current_ready_knowledge_versions(
            db,
            tenant_id=tenant_id,
            user_id=user_id,
            prompt_profile_id=prompt_profile_id,
            tenant_shared=tenant_shared,
        )
        chunk_count = sum(version.chunk_count for version in versions)
        if chunk_count > MAX_FROZEN_KNOWLEDGE_CHUNKS:
            raise CustomException(
                msg=(
                    f"当前场景关联知识共 {chunk_count} 个切片，超过单任务 "
                    f"{MAX_FROZEN_KNOWLEDGE_CHUNKS} 个上限，请减少资料后重试"
                ),
                status_code=status.HTTP_409_CONFLICT,
            )
        retriever = RETRIEVER_VERSION
        product_scope = {}
        if versions and settings.AI_CALL_KNOWLEDGE_EMBEDDING_DIR:
            if any(v.retrieval_version != SPOKEN_VERSION for v in versions):
                raise CustomException(msg="所选知识资料正在整理产品章节和常见问法，请稍后创建任务", status_code=409)
            retriever = SPOKEN_VERSION
            product_scope["products"] = await indexed_products(db, tenant_id, versions)
        result: dict[str, object] = {
            **product_scope,
            "promptProfileId": str(prompt_profile_id),
            "versionIds": [str(version.id) for version in versions],
            "versionSnapshotHash": knowledge_version_snapshot_hash(versions),
            "retrieverVersion": retriever,
            "frozenAt": frozen_at.isoformat(),
        }
        if tenant_shared:
            result["knowledgeScope"] = "TENANT"
        return result

    async def _resolve_validation_line(
        self,
        db: AsyncSession,
        tenant_id: str,
        validation: AiCallOutboundValidationModel,
    ) -> tuple[AiCallSipLineModel, SipLineSnapshot]:
        if validation.line_id is None or not validation.line_snapshot_json:
            raise CustomException(
                msg="校验结果缺少 SIP 外呼线路，请重新校验",
                status_code=status.HTTP_409_CONFLICT,
            )
        try:
            snapshot = SipLineSnapshot.model_validate_json(validation.line_snapshot_json)
        except Exception as exc:
            raise CustomException(
                msg="校验结果中的 SIP 线路快照无效，请重新校验",
                status_code=status.HTTP_409_CONFLICT,
            ) from exc
        if snapshot.line_id != str(validation.line_id):
            raise CustomException(
                msg="校验结果中的 SIP 线路快照不一致，请重新校验",
                status_code=status.HTTP_409_CONFLICT,
            )
        try:
            line, _ = await self.line_service.get_accessible_line(
                db,
                tenant_id,
                validation.line_id,
            )
        except CustomException as exc:
            raise CustomException(
                msg="校验绑定的 SIP 外呼线路已失效，请重新校验",
                status_code=status.HTTP_409_CONFLICT,
            ) from exc
        if not line.enabled:
            raise CustomException(
                msg="校验绑定的 SIP 外呼线路已停用，请重新校验",
                status_code=status.HTTP_409_CONFLICT,
            )
        return line, snapshot

    async def _copy_targets(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        validation_id: int,
        task_id: int,
        sip_config: SipOutboundConfig | None,
        required_keys: set[str],
    ) -> int:
        last_id = 0
        copied = 0
        while True:
            rows = (
                await db.scalars(
                    select(AiCallOutboundValidationRowModel)
                    .where(
                        AiCallOutboundValidationRowModel.tenant_id == tenant_id,
                        AiCallOutboundValidationRowModel.validation_id == validation_id,
                        AiCallOutboundValidationRowModel.is_valid.is_(True),
                        AiCallOutboundValidationRowModel.id > last_id,
                    )
                    .order_by(AiCallOutboundValidationRowModel.id)
                    .limit(self.target_copy_batch_size)
                )
            ).all()
            if not rows:
                return copied
            for row in rows:
                params = self._load_object(row.business_params_json or "{}")
                if any(not params.get(k) for k in required_keys) or params.keys() - required_keys - {"customerName"}:
                    raise CustomException(msg="提示词变量已变化，请重新校验名单", status_code=409)
                check_params(params)
            if sip_config is not None:
                for row in rows:
                    self._ensure_sip_target_allowed(
                        sip_config,
                        row.normalized_phone or row.phone_number or "",
                    )
            now = _now()
            db.add_all([
                AiCallOutboundTargetModel(
                    id=generate_snowflake_id(),
                    tenant_id=tenant_id,
                    task_id=task_id,
                    validation_id=validation_id,
                    source_validation_row_id=row.id,
                    source_row_number=row.row_number,
                    phone_number=row.normalized_phone or row.phone_number,
                    customer_name=row.customer_name,
                    business_params_json=row.business_params_json,
                    status="PENDING",
                    attempt_count=0,
                    latest_result=None,
                    created_at=now,
                    updated_at=now,
                )
                for row in rows
            ])
            await db.flush()
            copied += len(rows)
            last_id = rows[-1].id

    @staticmethod
    def _ensure_sip_target_allowed(
        config: SipOutboundConfig,
        phone_number: str,
    ) -> None:
        preflight = validate_sip_outbound_preflight(
            config,
            callee_phone_number=phone_number,
        )
        if not preflight.ok:
            raise CustomException(
                msg=preflight.message or "SIP 外呼配置不合法",
                status_code=status.HTTP_409_CONFLICT,
            )

    async def list_tasks(
        self,
        db: AsyncSession,
        tenant_id: str,
        *,
        user_id: int | None = None,
        page_num: int,
        page_size: int,
        task_name: str | None,
        task_status: str | None,
        begin_time: str | None,
        end_time: str | None,
        scene_code: str | None = None,
    ) -> tuple[list[OutboundTaskOut], int]:
        conditions = [AiCallOutboundTaskModel.tenant_id == tenant_id]
        if user_id is not None:
            conditions.append(AiCallOutboundTaskModel.created_by == user_id)
        if task_name and task_name.strip():
            conditions.append(AiCallOutboundTaskModel.task_name.contains(task_name.strip()))
        if task_status and task_status.strip():
            conditions.append(AiCallOutboundTaskModel.status == task_status.strip())
        if begin_time:
            conditions.append(
                AiCallOutboundTaskModel.created_at >= self._parse_datetime(begin_time)
            )
        if end_time:
            conditions.append(AiCallOutboundTaskModel.created_at <= self._parse_datetime(end_time))
        if scene_code and scene_code.strip():
            conditions.append(AiCallOutboundTaskModel.scene_code == scene_code.strip())
        total = int(
            await db.scalar(select(func.count(AiCallOutboundTaskModel.id)).where(*conditions)) or 0
        )
        tasks = (
            await db.scalars(
                select(AiCallOutboundTaskModel)
                .where(*conditions)
                .order_by(AiCallOutboundTaskModel.created_at.desc())
                .offset((page_num - 1) * page_size)
                .limit(page_size)
            )
        ).all()
        dialer_types_by_task = await self._attempt_dialer_types_by_task(
            db,
            tenant_id,
            [task.id for task in tasks],
        )
        failed_attempts_by_task = await self._failed_attempt_counts_by_task(
            db,
            tenant_id,
            [task.id for task in tasks],
        )
        outcome_counts = await self._business_result_counts_by_task(db, tenant_id, [task.id for task in tasks])
        deleted_scenes = set(await db.scalars(select(AiCallPromptProfileModel.scene_code).where(
            AiCallPromptProfileModel.tenant_id == tenant_id,
            AiCallPromptProfileModel.scene_code.in_([task.scene_code for task in tasks]),
            AiCallPromptProfileModel.deleted_at.is_not(None),
        )))
        return [
            self.task_out(
                task,
                prompt_scene_deleted=task.scene_code in deleted_scenes,
                attempt_dialer_types=dialer_types_by_task.get(task.id, []),
                failed_attempts=failed_attempts_by_task.get(task.id, 0),
                outcome_counts=outcome_counts.get(task.id),
            )
            for task in tasks
        ], total

    async def get_task_billing(
        self, db: AsyncSession, tenant_id: str, task_id: int,
    ) -> TaskBillingSummaryOut:
        task = await self._get_task(db, tenant_id, task_id)
        try:
            return await query_task_billing(db, task=task, client=self.credit_metering_client)
        except (CreditMeteringUnavailable, CreditMeteringRejected) as exc:
            raise CustomException(msg=f"任务费用核对失败：{exc}", status_code=503) from exc

    async def get_task(
        self,
        db: AsyncSession,
        tenant_id: str,
        task_id: int,
    ) -> OutboundTaskOut:
        task = await self._get_task(db, tenant_id, task_id)
        dialer_types_by_task = await self._attempt_dialer_types_by_task(
            db,
            tenant_id,
            [task.id],
        )
        failed_attempts_by_task = await self._failed_attempt_counts_by_task(
            db,
            tenant_id,
            [task.id],
        )
        outcome_counts = await self._business_result_counts_by_task(db, tenant_id, [task.id])
        deleted_scene = await db.scalar(select(AiCallPromptProfileModel.id).where(
            AiCallPromptProfileModel.tenant_id == tenant_id,
            AiCallPromptProfileModel.scene_code == task.scene_code,
            AiCallPromptProfileModel.deleted_at.is_not(None),
        ))
        return self.task_out(
            task,
            prompt_scene_deleted=deleted_scene is not None,
            attempt_dialer_types=dialer_types_by_task.get(task.id, []),
            failed_attempts=failed_attempts_by_task.get(task.id, 0),
            outcome_counts=outcome_counts.get(task.id),
        )

    async def update_schedule(
        self,
        db: AsyncSession,
        tenant_id: str,
        task_id: int,
        request: UpdateTaskScheduleRequest,
    ) -> AcceptedCommandOut:
        task = await self._get_task_for_update(db, tenant_id, task_id)
        if task.status != "SCHEDULED":
            raise CustomException(
                msg="仅待执行任务可以修改名称和计划执行时间",
                status_code=status.HTTP_409_CONFLICT,
            )
        task.task_name = request.task_name
        task.execution_mode = "scheduled"
        task.scheduled_at = self._parse_datetime(request.scheduled_at)
        task.next_dispatch_at = None
        task.updated_at = _now()
        await db.flush()
        return AcceptedCommandOut()

    async def run_action(
        self,
        db: AsyncSession,
        tenant_id: str,
        task_id: int,
        action: str,
    ) -> AcceptedCommandOut:
        # resume 需要先调外部计费 /eligibility 与对账 /query，必须放在获取任务行锁之前
        if action == "resume" and self.credit_metering_client is not None:
            preview = await db.scalar(
                select(AiCallOutboundTaskModel).where(
                    AiCallOutboundTaskModel.tenant_id == tenant_id,
                    AiCallOutboundTaskModel.id == task_id,
                )
            )
            if preview is None:
                raise CustomException(msg="外呼任务不存在", status_code=status.HTTP_404_NOT_FOUND)
            if preview.status == "PAUSED" and preview.answer_mode == "linphone":
                preview_tenant_id = preview.tenant_id
                owner_type = (getattr(preview, "billing_owner_type", None) or "USER").strip().upper()
                owner_id = (
                    str(getattr(preview, "billing_owner_id", None) or "").strip()
                    or (preview_tenant_id if owner_type == "TENANT" else str(preview.created_by))
                )
                if db.in_transaction():
                    await db.rollback()
                await prepare_outbound_credit_resume(
                    db,
                    client=self.credit_metering_client,
                    tenant_id=preview_tenant_id,
                    owner_id=owner_id,
                    owner_type=owner_type,
                )

        task = await self._get_task_for_update(db, tenant_id, task_id)
        allowed = {
            "pause": {"RUNNING"},
            "resume": {"PAUSED"},
            "stop": {"RUNNING", "PAUSED"},
            "cancel": {"SCHEDULED"},
        }
        idempotent_statuses = {
            "pause": {"PAUSING", "PAUSED"},
            "resume": {"RUNNING"},
            "stop": {"STOPPING", "STOPPED"},
            "cancel": {"CANCELLED"},
        }.get(action, set())
        if task.status in idempotent_statuses:
            return AcceptedCommandOut()
        if action not in allowed or task.status not in allowed[action]:
            raise CustomException(
                msg=f"任务当前状态不允许{self._action_name(action)}",
                status_code=status.HTTP_409_CONFLICT,
            )
        now = _now()
        if action == "pause":
            task.status = (
                "PAUSING" if await self._active_target_count(db, tenant_id, task_id) else "PAUSED"
            )
        elif action == "resume":
            task.status = "RUNNING"
            task.next_dispatch_at = None
            task.error_message = None
        else:
            await db.execute(
                update(AiCallOutboundTargetModel)
                .where(
                    AiCallOutboundTargetModel.tenant_id == tenant_id,
                    AiCallOutboundTargetModel.task_id == task_id,
                    AiCallOutboundTargetModel.status.in_(["PENDING", "RETRY_WAIT"]),
                )
                .values(
                    status="CANCELLED",
                    next_attempt_at=None,
                    updated_at=now,
                )
            )
            await db.flush()
            batch_ids = (
                await db.scalars(
                    select(AiCallOutboundTargetModel.exception_batch_id)
                    .where(
                        AiCallOutboundTargetModel.tenant_id == tenant_id,
                        AiCallOutboundTargetModel.task_id == task_id,
                        AiCallOutboundTargetModel.exception_batch_id.is_not(None),
                    )
                    .distinct()
                )
            ).all()
            for batch_id in batch_ids:
                batch = await db.scalar(
                    select(AiCallOutboundExceptionBatchModel)
                    .where(
                        AiCallOutboundExceptionBatchModel.tenant_id == tenant_id,
                        AiCallOutboundExceptionBatchModel.id == batch_id,
                        AiCallOutboundExceptionBatchModel.status.in_({"RUNNING", "PAUSED"}),
                    )
                    .with_for_update()
                )
                if batch is not None:
                    await complete_exception_batch_if_done(db, batch, now)
            if action == "stop":
                has_active_target = bool(await self._active_target_count(db, tenant_id, task_id))
                task.status = "STOPPING" if has_active_target else "STOPPED"
                task.ended_at = None if has_active_target else now
            else:
                task.status = "CANCELLED"
                task.ended_at = now
            await self._sync_task_counts(db, task)
        task.updated_at = now
        await db.flush()
        return AcceptedCommandOut()

    @staticmethod
    async def _active_target_count(
        db: AsyncSession,
        tenant_id: str,
        task_id: int,
    ) -> int:
        return int(
            await db.scalar(
                select(func.count(AiCallOutboundTargetModel.id)).where(
                    AiCallOutboundTargetModel.tenant_id == tenant_id,
                    AiCallOutboundTargetModel.task_id == task_id,
                    AiCallOutboundTargetModel.status.in_(["DIALING", "IN_CALL"]),
                )
            )
            or 0
        )

    @staticmethod
    async def _sync_task_counts(
        db: AsyncSession,
        task: AiCallOutboundTaskModel,
    ) -> None:
        await refresh_task_counters(db, task, _now())

    async def list_targets(
        self,
        db: AsyncSession,
        tenant_id: str,
        task_id: int,
        *,
        page_num: int,
        page_size: int,
        phone_number: str | None,
        customer_name: str | None,
        target_status: str | None,
    ) -> tuple[list[OutboundTargetOut], int]:
        await self._get_task(db, tenant_id, task_id)
        conditions = [
            AiCallOutboundTargetModel.tenant_id == tenant_id,
            AiCallOutboundTargetModel.task_id == task_id,
        ]
        if phone_number and phone_number.strip():
            conditions.append(AiCallOutboundTargetModel.phone_number.contains(phone_number.strip()))
        if customer_name and customer_name.strip():
            conditions.append(
                AiCallOutboundTargetModel.customer_name.contains(customer_name.strip())
            )
        if target_status and target_status.strip():
            conditions.append(AiCallOutboundTargetModel.status == target_status.strip())
        total = int(
            await db.scalar(select(func.count(AiCallOutboundTargetModel.id)).where(*conditions))
            or 0
        )
        targets = (
            await db.scalars(
                select(AiCallOutboundTargetModel)
                .where(*conditions)
                .order_by(
                    AiCallOutboundTargetModel.source_row_number,
                    AiCallOutboundTargetModel.id,
                )
                .offset((page_num - 1) * page_size)
                .limit(page_size)
            )
        ).all()
        latest_attempts = await self._latest_attempts_by_target(
            db,
            tenant_id,
            [target.id for target in targets],
        )
        active_call_ids = await self._active_call_ids_by_target(
            db,
            tenant_id,
            [target.id for target in targets],
        )
        outputs: list[OutboundTargetOut] = []
        for target in targets:
            dialer_type, status_code, provider_reason, hangup_cause, answer_type = (
                latest_attempts.get(target.id) or (None, None, None, None, None)
            )
            active_call_id, active_call_status, active_attempt_status = active_call_ids.get(
                target.id,
                (None, None, None),
            )
            outputs.append(
                self.target_out(
                    target,
                    answer_type=answer_type,
                    latest_dialer_type=dialer_type,
                    provider_status_code=status_code,
                    provider_reason=provider_reason,
                    hangup_cause=hangup_cause,
                    active_call_id=active_call_id,
                    active_call_status=active_call_status,
                    active_attempt_status=active_attempt_status,
                )
            )
        return outputs, total

    async def _resolve_references(
        self,
        db: AsyncSession,
        tenant_id: str,
        request: SingleValidationRequest | CreateTaskRequest,
        *,
        user_id: int,
        lock_tenant_voice: bool = False,
    ) -> tuple[
        AiCallOutboundRuleModel,
        AiCallPromptProfileModel,
        AiCallVoiceProfileModel | AiCallTenantVoiceProfileModel,
    ]:
        model = request.model or REACH_REALTIME_MODEL
        try:
            validate_realtime_model(
                model,
                entry_type=request.answer_mode,
                configured_model=settings.QWEN_REALTIME_MODEL,
                vad_type=settings.QWEN_REALTIME_TURN_DETECTION_TYPE,
                customer_speech_review_enabled=settings.AI_CALL_CUSTOMER_SPEECH_REVIEW_ENABLED,
                workspace_realtime_url=settings.DASHSCOPE_WORKSPACE_REALTIME_URL,
            )
        except ValueError as exc:
            raise CustomException(msg=str(exc), status_code=400) from exc
        rule_id = self._business_id(request.rule_id, "ruleId")
        rule = await db.scalar(
            select(AiCallOutboundRuleModel).where(
                AiCallOutboundRuleModel.tenant_id == tenant_id,
                AiCallOutboundRuleModel.id == rule_id,
                AiCallOutboundRuleModel.deleted.is_(False),
            )
        )
        if rule is None:
            raise CustomException(
                msg="呼叫规则不存在",
                status_code=status.HTTP_400_BAD_REQUEST,
            )
        if not rule.enabled:
            raise CustomException(
                msg="呼叫规则不可用",
                status_code=status.HTTP_400_BAD_REQUEST,
            )

        prompt_conditions = [
            AiCallPromptProfileModel.tenant_id == tenant_id,
            AiCallPromptProfileModel.scene_code == request.scene_code,
        ]
        if request.prompt_profile_id:
            prompt_conditions.append(
                AiCallPromptProfileModel.id
                == self._business_id(request.prompt_profile_id, "promptProfileId")
            )
        prompt_stmt = select(AiCallPromptProfileModel).where(*prompt_conditions)
        if lock_tenant_voice:
            prompt_stmt = prompt_stmt.with_for_update().execution_options(populate_existing=True)
        prompt = await db.scalar(prompt_stmt)
        if prompt is None:
            raise CustomException(
                msg="提示词不存在或与场景不匹配",
                status_code=status.HTTP_400_BAD_REQUEST,
            )
        if prompt.deleted_at is not None or prompt.lifecycle_status != "READY":
            raise CustomException(msg="该场景已删除或仍为草稿，不能用于新任务", status_code=409)
        voice = await self._resolve_voice(
            db,
            tenant_id=tenant_id,
            user_id=user_id,
            voice=request.voice,
            lock_tenant_voice=lock_tenant_voice,
            target_model=model,
        )
        return rule, prompt, voice

    @staticmethod
    async def _resolve_voice(
        db: AsyncSession,
        *,
        tenant_id: str,
        voice: str,
        lock_tenant_voice: bool,
        user_id: int | None = None,
        target_model: str | None = None,
    ) -> AiCallVoiceProfileModel | AiCallTenantVoiceProfileModel:
        builtin_voice = await db.scalar(
            select(AiCallVoiceProfileModel)
            .where(
                AiCallVoiceProfileModel.target_model == (target_model or REACH_REALTIME_MODEL),
                AiCallVoiceProfileModel.voice_type == "内置",
                AiCallVoiceProfileModel.voice == voice,
            )
            .order_by(AiCallVoiceProfileModel.sort_order, AiCallVoiceProfileModel.id)
            .limit(1)
        )
        if builtin_voice is not None:
            return builtin_voice

        tenant_conditions = [
            AiCallTenantVoiceProfileModel.tenant_id == tenant_id,
            AiCallTenantVoiceProfileModel.target_model == (target_model or REACH_REALTIME_MODEL),
            AiCallTenantVoiceProfileModel.voice == voice,
        ]
        if user_id is not None:
            tenant_conditions.append(AiCallTenantVoiceProfileModel.created_by == user_id)
        tenant_statement = select(AiCallTenantVoiceProfileModel).where(*tenant_conditions)
        if lock_tenant_voice:
            tenant_statement = tenant_statement.with_for_update(read=True)
        tenant_voice = await db.scalar(tenant_statement)
        if tenant_voice is not None:
            if tenant_voice.status != "ENABLED":
                raise CustomException(
                    msg="自定义音色当前不可用",
                    status_code=status.HTTP_409_CONFLICT,
                )
            return tenant_voice

        raise CustomException(
            msg="音色不存在",
            status_code=status.HTTP_400_BAD_REQUEST,
        )

    @staticmethod
    async def _get_rule(
        db: AsyncSession,
        tenant_id: str,
        rule_id: int,
    ) -> AiCallOutboundRuleModel:
        rule = await db.scalar(
            select(AiCallOutboundRuleModel).where(
                AiCallOutboundRuleModel.tenant_id == tenant_id,
                AiCallOutboundRuleModel.id == rule_id,
                AiCallOutboundRuleModel.deleted.is_(False),
            )
        )
        if rule is None:
            raise CustomException(
                msg="呼叫规则不存在",
                status_code=status.HTTP_404_NOT_FOUND,
            )
        return rule

    @staticmethod
    async def _get_task(
        db: AsyncSession,
        tenant_id: str,
        task_id: int,
    ) -> AiCallOutboundTaskModel:
        task = await db.scalar(
            select(AiCallOutboundTaskModel).where(
                AiCallOutboundTaskModel.tenant_id == tenant_id,
                AiCallOutboundTaskModel.id == task_id,
            )
        )
        if task is None:
            raise CustomException(
                msg="外呼任务不存在",
                status_code=status.HTTP_404_NOT_FOUND,
            )
        return task

    async def get_browser_call(
        self, db: AsyncSession, tenant_id: str, task_id: int, call_id: str,
    ) -> AiCallRecordModel:
        task = await self._get_task(db, tenant_id, task_id)
        row = (await db.execute(
            select(AiCallRecordModel, AiCallOutboundAttemptModel.id).join(
                AiCallOutboundAttemptModel,
                AiCallOutboundAttemptModel.call_id == AiCallRecordModel.call_id,
            ).where(
                AiCallRecordModel.tenant_id == tenant_id,
                AiCallRecordModel.call_id == call_id,
                AiCallOutboundAttemptModel.tenant_id == tenant_id,
                AiCallOutboundAttemptModel.task_id == task_id,
            )
        )).first()
        if row is None:
            raise CustomException(msg="任务通话不存在", status_code=404)
        record, attempt_id = row
        owner = record.runtime_control_mode == "owner_command_v1"
        if (record.business_type, record.business_id) != (
            ("outbound_attempt", str(attempt_id)) if owner else ("outbound_task", str(task_id))
        ):
            raise CustomException(msg="任务通话不存在", status_code=404)
        if task.answer_mode != "web" or record.entry_type != "web":
            raise CustomException(msg="该任务通话不支持浏览器接听", status_code=409)
        return record

    @staticmethod
    async def _get_task_for_update(
        db: AsyncSession,
        tenant_id: str,
        task_id: int,
    ) -> AiCallOutboundTaskModel:
        task = await db.scalar(
            select(AiCallOutboundTaskModel)
            .where(
                AiCallOutboundTaskModel.tenant_id == tenant_id,
                AiCallOutboundTaskModel.id == task_id,
            )
            .with_for_update()
        )
        if task is None:
            raise CustomException(
                msg="外呼任务不存在",
                status_code=status.HTTP_404_NOT_FOUND,
            )
        return task

    @staticmethod
    def rule_out(rule: AiCallOutboundRuleModel) -> CallRuleOut:
        return CallRuleOut(
            rule_id=str(rule.id),
            rule_name=rule.rule_name,
            enabled=rule.enabled,
            call_windows=OutboundRuleTaskService._load_list(rule.call_windows_json),
            retry_count=rule.retry_count,
            retry_intervals_minutes=OutboundRuleTaskService._load_list(rule.retry_intervals_json),
            retryable_results=OutboundRuleTaskService._load_list(rule.retryable_results_json),
            updated_at=OutboundRuleTaskService._format_datetime(rule.updated_at) or "",
        )

    @staticmethod
    def task_out(
        task: AiCallOutboundTaskModel,
        *,
        attempt_dialer_types: list[str] | None = None,
        failed_attempts: int = 0,
        outcome_counts: tuple[int, int] | None = None,
        prompt_scene_deleted: bool = False,
    ) -> OutboundTaskOut:
        prompt_snapshot = OutboundRuleTaskService._load_object(task.config_snapshot_json).get("prompt") or {}
        return OutboundTaskOut(
            task_id=str(task.id),
            task_name=task.task_name,
            task_mode=task.task_mode,
            answer_mode=task.answer_mode,
            model=(
                (OutboundRuleTaskService._load_object(task.config_snapshot_json).get("request") or {}).get("model")
                or task.voice_target_model
                or (OutboundRuleTaskService._load_object(task.config_snapshot_json).get("voice") or {}).get("targetModel")
            ),
            status=task.status,
            total_targets=task.total_targets,
            completed_targets=task.completed_targets,
            connected_targets=outcome_counts[0] if outcome_counts is not None else task.connected_targets,
            failed_targets=outcome_counts[1] if outcome_counts is not None else task.failed_targets,
            failed_attempts=failed_attempts,
            attempt_dialer_types=attempt_dialer_types or [],
            execution_mode=task.execution_mode,
            scheduled_at=OutboundRuleTaskService._format_datetime(task.scheduled_at),
            next_dispatch_at=OutboundRuleTaskService._format_business_datetime(
                task.next_dispatch_at
            ),
            started_at=OutboundRuleTaskService._format_datetime(task.started_at),
            ended_at=OutboundRuleTaskService._format_datetime(task.ended_at),
            prompt_profile_id=task.prompt_profile_id,
            prompt_name=task.prompt_name,
            prompt_scene_deleted=prompt_scene_deleted,
            prompt_version_no=prompt_snapshot.get("versionNo"),
            prompt_config_revision=prompt_snapshot.get("configRevision"),
            prompt_content_hash=prompt_snapshot.get("contentHash"),
            scene_code=task.scene_code,
            voice=task.voice,
            voice_name=task.voice_name,
            voice_type=task.voice_type,
            voice_target_model=task.voice_target_model,
            rule_id=str(task.rule_id),
            rule_name=task.rule_name,
            rule_summary=task.rule_summary,
            line_id=str(task.line_id) if task.line_id is not None else None,
            line_name=task.line_name,
            line_snapshot=OutboundRuleTaskService._task_line_snapshot_out(task),
            created_by_name=task.created_by_name,
            created_at=OutboundRuleTaskService._format_datetime(task.created_at) or "",
            updated_at=OutboundRuleTaskService._format_datetime(task.updated_at) or "",
            error_message=task.error_message,
        )

    @staticmethod
    def _task_line_snapshot_out(
        task: AiCallOutboundTaskModel,
    ) -> OutboundTaskLineSnapshotOut | None:
        try:
            config_snapshot = json.loads(task.config_snapshot_json)
            line_snapshot = SipLineSnapshot.model_validate(config_snapshot.get("sipLine"))
        except (AttributeError, TypeError, ValueError):
            return None
        if task.line_id is not None and line_snapshot.line_id != str(task.line_id):
            return None
        return OutboundTaskLineSnapshotOut(
            line_id=line_snapshot.line_id,
            line_code=line_snapshot.line_code,
            line_name=line_snapshot.line_name,
        )

    @staticmethod
    def target_out(
        target: AiCallOutboundTargetModel,
        *,
        answer_type: str | None = None,
        latest_dialer_type: str | None = None,
        provider_status_code: str | None = None,
        provider_reason: str | None = None,
        hangup_cause: str | None = None,
        active_call_id: str | None = None,
        active_call_status: str | None = None,
        active_attempt_status: str | None = None,
    ) -> OutboundTargetOut:
        return OutboundTargetOut(
            target_id=str(target.id),
            task_id=str(target.task_id),
            customer_name=target.customer_name,
            phone_number=_mask_phone_number(target.phone_number),
            status=target.status,
            attempt_count=target.attempt_count,
            latest_result=business_call_result(target.latest_result, answer_type),
            answer_type=answer_type,
            latest_dialer_type=latest_dialer_type,
            provider_status_code=provider_status_code,
            provider_reason=provider_reason,
            hangup_cause=hangup_cause,
            active_call_id=active_call_id,
            active_call_status=active_call_status,
            active_attempt_status=active_attempt_status,
            updated_at=OutboundRuleTaskService._format_datetime(target.updated_at) or "",
        )

    @staticmethod
    async def _attempt_dialer_types_by_task(
        db: AsyncSession,
        tenant_id: str,
        task_ids: list[int],
    ) -> dict[int, list[str]]:
        if not task_ids:
            return {}
        rows = (
            await db.execute(
                select(
                    AiCallOutboundAttemptModel.task_id,
                    AiCallOutboundAttemptModel.dialer_type,
                )
                .where(
                    AiCallOutboundAttemptModel.tenant_id == tenant_id,
                    AiCallOutboundAttemptModel.task_id.in_(task_ids),
                    AiCallOutboundAttemptModel.dialer_type.is_not(None),
                )
                .distinct()
            )
        ).all()
        result: dict[int, set[str]] = {}
        for task_id, dialer_type in rows:
            if dialer_type:
                result.setdefault(task_id, set()).add(dialer_type)
        return {task_id: sorted(dialer_types) for task_id, dialer_types in result.items()}

    @staticmethod
    async def _failed_attempt_counts_by_task(
        db: AsyncSession,
        tenant_id: str,
        task_ids: list[int],
    ) -> dict[int, int]:
        if not task_ids:
            return {}
        rows = (
            await db.execute(
                select(
                    AiCallOutboundAttemptModel.task_id,
                    func.count(AiCallOutboundAttemptModel.id),
                )
                .where(
                    AiCallOutboundAttemptModel.tenant_id == tenant_id,
                    AiCallOutboundAttemptModel.task_id.in_(task_ids),
                    AiCallOutboundAttemptModel.status == "FAILED",
                )
                .group_by(AiCallOutboundAttemptModel.task_id)
            )
        ).all()
        return {task_id: int(count) for task_id, count in rows}

    @staticmethod
    async def _business_result_counts_by_task(
        db: AsyncSession,
        tenant_id: str,
        task_ids: list[int],
    ) -> dict[int, tuple[int, int]]:
        if not task_ids:
            return {}
        target = AiCallOutboundTargetModel
        attempt = AiCallOutboundAttemptModel
        # 异常补呼保留原任务结果；历史记录在读取时按新口径统计，不触发重拨。
        in_exception = target.exception_category.is_not(None)
        result = business_call_result_expression(
            func.coalesce(
                attempt.call_result,
                case((in_exception, target.exception_source_result), else_=target.latest_result),
            ),
            attempt.call_id,
        )
        connected = result.in_({"connected", "early_hangup"})
        rows = (
            await db.execute(
                select(
                    target.task_id,
                    func.sum(case((connected, 1), else_=0)),
                    func.sum(case((connected, 0), else_=1)),
                )
                .outerjoin(
                    attempt,
                    and_(
                        attempt.tenant_id == target.tenant_id,
                        attempt.target_id == target.id,
                        attempt.attempt_no
                        == case(
                            (in_exception, target.exception_original_attempt_count),
                            else_=target.attempt_count,
                        ),
                    ),
                )
                .where(
                    target.tenant_id == tenant_id,
                    target.task_id.in_(task_ids),
                    or_(in_exception, target.status == "COMPLETED"),
                )
                .group_by(target.task_id)
            )
        ).all()
        return {task_id: (int(connected), int(failed)) for task_id, connected, failed in rows}

    @staticmethod
    async def _latest_attempts_by_target(
        db: AsyncSession,
        tenant_id: str,
        target_ids: list[int],
    ) -> dict[
        int,
        tuple[str | None, str | None, str | None, str | None, str | None],
    ]:
        if not target_ids:
            return {}
        rows = (
            await db.execute(
                select(
                    AiCallOutboundAttemptModel.target_id,
                    AiCallOutboundAttemptModel.dialer_type,
                    AiCallOutboundAttemptModel.provider_status_code,
                    AiCallOutboundAttemptModel.provider_reason,
                    AiCallOutboundAttemptModel.hangup_cause,
                    AiCallOutboundAttemptModel.call_result,
                    AiCallSemanticAnalysisModel.analysis_status,
                    AiCallSemanticAnalysisModel.analysis_result,
                )
                .outerjoin(
                    AiCallSemanticAnalysisModel,
                    and_(
                        AiCallSemanticAnalysisModel.call_id == AiCallOutboundAttemptModel.call_id,
                        AiCallSemanticAnalysisModel.analysis_scene_code
                        == "ai_call_semantic_analysis",
                    ),
                )
                .where(
                    AiCallOutboundAttemptModel.tenant_id == tenant_id,
                    AiCallOutboundAttemptModel.target_id.in_(target_ids),
                )
                .order_by(
                    AiCallOutboundAttemptModel.target_id,
                    AiCallOutboundAttemptModel.attempt_no.desc(),
                )
            )
        ).all()
        result: dict[
            int,
            tuple[str | None, str | None, str | None, str | None, str | None],
        ] = {}
        for (
            target_id,
            dialer_type,
            status_code,
            provider_reason,
            hangup_cause,
            call_result,
            analysis_status,
            analysis_result_raw,
        ) in rows:
            try:
                analysis_result = json.loads(analysis_result_raw or "{}")
            except (TypeError, ValueError):
                analysis_result = {}
            result.setdefault(
                target_id,
                (
                    dialer_type,
                    status_code,
                    provider_reason,
                    hangup_cause,
                    detect_answer_type(
                        call_result=call_result,
                        analysis_status=analysis_status,
                        analysis_result=analysis_result,
                    ),
                ),
            )
        return result

    @staticmethod
    async def _active_call_ids_by_target(
        db: AsyncSession,
        tenant_id: str,
        target_ids: list[int],
    ) -> dict[int, tuple[str, str | None, str]]:
        if not target_ids:
            return {}
        rows = (
            await db.execute(
                select(
                    AiCallOutboundAttemptModel.target_id,
                    AiCallOutboundAttemptModel.call_id,
                    AiCallRecordModel.status,
                    AiCallOutboundAttemptModel.status,
                )
                .outerjoin(
                    AiCallRecordModel,
                    and_(
                        AiCallRecordModel.tenant_id == AiCallOutboundAttemptModel.tenant_id,
                        AiCallRecordModel.call_id == AiCallOutboundAttemptModel.call_id,
                    ),
                )
                .where(
                    AiCallOutboundAttemptModel.tenant_id == tenant_id,
                    AiCallOutboundAttemptModel.target_id.in_(target_ids),
                    AiCallOutboundAttemptModel.status.in_({
                        "QUEUED",
                        "STARTING",
                        "DIALING",
                        "IN_CALL",
                    }),
                )
                .order_by(
                    AiCallOutboundAttemptModel.target_id,
                    AiCallOutboundAttemptModel.attempt_no.desc(),
                )
            )
        ).all()
        result: dict[int, tuple[str, str | None, str]] = {}
        for target_id, call_id, call_status, attempt_status in rows:
            result.setdefault(target_id, (call_id, call_status, attempt_status))
        return result

    @staticmethod
    def _rule_summary(rule: AiCallOutboundRuleModel) -> str:
        windows = OutboundRuleTaskService._load_list(rule.call_windows_json)
        window_text = "、".join(
            f"{item.get('startTime', '')}–{item.get('endTime', '')}"
            for item in windows
            if isinstance(item, dict)
        )
        return f"{window_text}，最多重试 {rule.retry_count} 次"

    @staticmethod
    def _fingerprint(request: CreateTaskRequest) -> str:
        payload = {
            "validationId": request.validation_id,
            "config": request.config_dict(),
        }
        return hashlib.sha256(_json(payload).encode()).hexdigest()

    @staticmethod
    def _business_id(value: str, field: str) -> int:
        try:
            result = int(value)
        except (TypeError, ValueError) as exc:
            raise CustomException(
                msg=f"{field} 不合法",
                status_code=status.HTTP_400_BAD_REQUEST,
            ) from exc
        if result <= 0:
            raise CustomException(
                msg=f"{field} 不合法",
                status_code=status.HTTP_400_BAD_REQUEST,
            )
        return result

    @staticmethod
    def _parse_datetime(value: str | None) -> datetime:
        if not value:
            raise CustomException(
                msg="计划执行时间不能为空",
                status_code=status.HTTP_400_BAD_REQUEST,
            )
        try:
            return (
                datetime
                .strptime(value, "%Y-%m-%d %H:%M:%S")
                .replace(tzinfo=ZoneInfo(settings.AI_CALL_OUTBOUND_TIMEZONE))
                .astimezone(timezone.utc)
            )
        except ValueError as exc:
            raise CustomException(
                msg="时间格式必须为 YYYY-MM-DD HH:mm:ss",
                status_code=status.HTTP_400_BAD_REQUEST,
            ) from exc

    @staticmethod
    def _format_datetime(value: datetime | None) -> str | None:
        if value is None:
            return None
        aware_value = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return aware_value.astimezone(ZoneInfo(settings.AI_CALL_OUTBOUND_TIMEZONE)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

    @staticmethod
    def _format_business_datetime(value: datetime | None) -> str | None:
        return OutboundRuleTaskService._format_datetime(value)

    @staticmethod
    def _load_list(value: str) -> list:
        try:
            result = json.loads(value)
        except json.JSONDecodeError:
            return []
        return result if isinstance(result, list) else []

    @staticmethod
    def _load_object(value: str) -> dict:
        try:
            result = json.loads(value)
        except json.JSONDecodeError as exc:
            raise CustomException(
                msg="校验固化配置损坏，请重新校验",
                status_code=status.HTTP_409_CONFLICT,
            ) from exc
        if not isinstance(result, dict):
            raise CustomException(
                msg="校验固化配置损坏，请重新校验",
                status_code=status.HTTP_409_CONFLICT,
            )
        return result

    @staticmethod
    def _action_name(action: str) -> str:
        return {
            "pause": "暂停",
            "resume": "恢复",
            "stop": "停止",
            "cancel": "取消",
        }.get(action, "执行该操作")

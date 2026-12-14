"""Reach AI 内网数据交接接口（基于 lingchen_sdk.fastapi.build_internal_transfer_router 标准脚手架）。

安全与合规约束：
- 存在运行中外呼任务、在途拨号 attempt、运行中邮件任务或未结算计费 Outbox 时，返回 HTTP 409 拦截；
- `reach_credit_usage_outbox.owner_id` 历史账务记录严禁改写；
- `reach_email_account` 含个人邮箱 SMTP/IMAP 密码与 Outlook OAuth Token，严禁移交，仅在交接邮件模块前自动停用；
- `reach:voice`（自定义复刻音色）绑定声音权利人授权 `consent_user_id`，默认不纳入交接。
"""

from __future__ import annotations

import os
from collections.abc import AsyncGenerator
from typing import Any

from fastapi import HTTPException
from lingchen_sdk.fastapi import (
    InflightCheckSpec,
    OwnershipTransferRequest,
    TransferModuleSpec,
    TransferTableSpec,
    build_internal_transfer_router,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config.setting import settings
from app.core.database import async_db_session

_ALLOWED_CLIENTS = frozenset({"ruoyi-system"})
_BIGINT_OWNER_MARKERS = (
    "created_by = :from_uid",
    "created_by = :to_uid",
)


def _parse_int_uid(raw: Any) -> int:
    try:
        uid = int(str(raw).strip())
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail={"message": "用户 ID 必须为整数"}) from exc
    if uid <= 0:
        raise HTTPException(status_code=400, detail={"message": "用户 ID 必须为正整数"})
    return uid


class _BigintAwareTransferSession:
    """将 SDK 传入的字符串 from_uid/to_uid 按目标列类型安全转为 BIGINT 整数。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def execute(
        self,
        statement: Any,
        params: dict[str, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        if params is not None and ("from_uid" in params or "to_uid" in params):
            sql_text = str(statement)
            if any(marker in sql_text for marker in _BIGINT_OWNER_MARKERS):
                coerced = dict(params)
                if "from_uid" in coerced and not isinstance(coerced["from_uid"], int):
                    coerced["from_uid"] = _parse_int_uid(coerced["from_uid"])
                if "to_uid" in coerced and not isinstance(coerced["to_uid"], int):
                    coerced["to_uid"] = _parse_int_uid(coerced["to_uid"])
                params = coerced
        return await self._session.execute(statement, params, *args, **kwargs)

    async def commit(self) -> None:
        await self._session.commit()

    async def rollback(self) -> None:
        await self._session.rollback()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._session, name)


async def transfer_db_getter() -> AsyncGenerator[_BigintAwareTransferSession, None]:
    async with async_db_session() as session:
        try:
            yield _BigintAwareTransferSession(session)
        except Exception:
            await session.rollback()
            raise


def _resolve_transfer_secret() -> str | None:
    secret = (
        settings.LINGCHEN_INTERNAL_TRANSFER_SECRET
        or settings.LINGCHEN_INTERNAL_DATA_VIEW_SECRET
        or os.getenv("LINGCHEN_INTERNAL_TRANSFER_SECRET")
        or os.getenv("LINGCHEN_INTERNAL_DATA_VIEW_SECRET")
        or os.getenv("LINGCHEN_DATA_VIEW_SECRET")
        or ""
    ).strip()
    return secret or None


async def _before_transfer_tasks(db: Any, payload: OwnershipTransferRequest) -> int:
    from_uid = _parse_int_uid(payload.from_user_id)
    from_uid_str = str(payload.from_user_id)
    to_uid_str = str(payload.to_user_id)
    to_name = (payload.to_user_name or "").strip()
    # 始终清理交接源的补呼活跃槽位，避免与接手人活跃补呼冲突；同步更新历史 USER 计费池未终态任务的计费归属
    await db.execute(
        text(
            """
            UPDATE ai_call_outbound_exception_batch
            SET active_slot = NULL,
                billing_owner_id = CASE
                    WHEN billing_owner_type = 'USER' AND billing_owner_id = :from_uid_str THEN :to_uid_str
                    ELSE billing_owner_id
                END
            WHERE tenant_id = :tenant_id AND created_by = :from_uid
            """
        ),
        {
            "tenant_id": payload.tenant_id,
            "from_uid": from_uid,
            "from_uid_str": from_uid_str,
            "to_uid_str": to_uid_str,
        },
    )
    await db.execute(
        text(
            """
            UPDATE ai_call_outbound_task
            SET billing_owner_id = :to_uid_str
            WHERE tenant_id = :tenant_id
              AND created_by = :from_uid
              AND billing_owner_type = 'USER'
              AND billing_owner_id = :from_uid_str
              AND status NOT IN ('COMPLETED', 'STOPPED', 'CANCELLED', 'FAILED')
            """
        ),
        {
            "tenant_id": payload.tenant_id,
            "from_uid": from_uid,
            "from_uid_str": from_uid_str,
            "to_uid_str": to_uid_str,
        },
    )
    if to_name:
        await db.execute(
            text(
                """
                UPDATE ai_call_outbound_task
                SET created_by_name = :to_name
                WHERE tenant_id = :tenant_id AND created_by = :from_uid
                """
            ),
            {"to_name": to_name, "tenant_id": payload.tenant_id, "from_uid": from_uid},
        )
        await db.execute(
            text(
                """
                UPDATE ai_call_outbound_exception_batch
                SET created_by_name = :to_name
                WHERE tenant_id = :tenant_id AND created_by = :from_uid
                """
            ),
            {"to_name": to_name, "tenant_id": payload.tenant_id, "from_uid": from_uid},
        )
    return 0


async def _before_transfer_email(db: Any, payload: OwnershipTransferRequest) -> int:
    """邮件交接前停用转出人个人邮箱凭据（不移交凭据），并清理唯一键冲突行防止交接回滚。"""
    params = {
        "tenant_id": payload.tenant_id,
        "from_uid": str(payload.from_user_id),
        "to_uid": str(payload.to_user_id),
    }
    await db.execute(
        text(
            """
            UPDATE reach_email_account
            SET status = 'disabled'
            WHERE tenant_id = :tenant_id AND owner_id = :from_uid AND status <> 'disabled'
            """
        ),
        params,
    )
    await db.execute(
        text(
            """
            DELETE FROM reach_email_suppression src
            WHERE src.tenant_id = :tenant_id AND src.owner_id = :from_uid
              AND EXISTS (
                  SELECT 1 FROM reach_email_suppression dst
                  WHERE dst.tenant_id = :tenant_id
                    AND dst.owner_id = :to_uid
                    AND dst.email = src.email
              )
            """
        ),
        params,
    )
    await db.execute(
        text(
            """
            DELETE FROM reach_email_message src
            WHERE src.tenant_id = :tenant_id AND src.owner_id = :from_uid
              AND src.dedup_key IS NOT NULL
              AND EXISTS (
                  SELECT 1 FROM reach_email_message dst
                  WHERE dst.tenant_id = :tenant_id
                    AND dst.owner_id = :to_uid
                    AND dst.dedup_key = src.dedup_key
              )
            """
        ),
        params,
    )
    return 0


_GLOBAL_INFLIGHT_CHECKS: tuple[InflightCheckSpec, ...] = (
    InflightCheckSpec(
        tag="reach_active_attempt",
        label="在途外呼通话",
        sql="""
        SELECT count(*)
        FROM ai_call_outbound_attempt a
        JOIN ai_call_outbound_task t ON t.id = a.task_id
        WHERE a.tenant_id = :tenant_id
          AND t.created_by = :from_uid
          AND a.status IN ('STARTING', 'DIALING', 'IN_CALL')
        """,
    ),
    InflightCheckSpec(
        tag="reach_unsettled_outbox",
        label="未结算个人池计费 Outbox",
        sql="""
        SELECT count(*)
        FROM reach_credit_usage_outbox
        WHERE tenant_id = :tenant_id
          AND owner_id = :from_uid
          AND status IN ('admission', 'pending', 'sending', 'failed', 'adjustment', 'blocked')
        """,
    ),
)

_MODULES: tuple[TransferModuleSpec, ...] = (
    TransferModuleSpec(
        resource_code="reach:task",
        resource_name="外呼任务与名单",
        inflight_checks=(
            InflightCheckSpec(
                tag="reach_running_task",
                label="运行中外呼任务",
                sql="""
                SELECT count(*) FROM ai_call_outbound_task
                WHERE tenant_id = :tenant_id
                  AND created_by = :from_uid
                  AND status IN ('RUNNING', 'PAUSING')
                """,
            ),
            InflightCheckSpec(
                tag="reach_running_exception_batch",
                label="运行中异常补呼批次",
                sql="""
                SELECT count(*) FROM ai_call_outbound_exception_batch
                WHERE tenant_id = :tenant_id
                  AND created_by = :from_uid
                  AND status IN ('RUNNING')
                """,
            ),
        ),
        before_transfer=_before_transfer_tasks,
        tables=(
            TransferTableSpec(table="ai_call_outbound_task", owner_column="created_by"),
            TransferTableSpec(table="ai_call_outbound_validation", owner_column="created_by"),
            TransferTableSpec(table="ai_call_outbound_exception_batch", owner_column="created_by"),
        ),
    ),
    TransferModuleSpec(
        resource_code="reach:record",
        resource_name="通话记录与分析",
        tables=(
            TransferTableSpec(table="ai_call_record", owner_column="created_by"),
        ),
    ),
    TransferModuleSpec(
        resource_code="reach:knowledge",
        resource_name="知识库",
        tables=(
            TransferTableSpec(table="ai_call_knowledge_item", owner_column="created_by"),
            TransferTableSpec(table="ai_call_knowledge_version", owner_column="created_by"),
            TransferTableSpec(table="ai_call_prompt_knowledge_binding", owner_column="created_by"),
        ),
    ),
    TransferModuleSpec(
        resource_code="reach:prompt",
        resource_name="话术与规则",
        tables=(
            TransferTableSpec(table="ai_call_prompt_profile", owner_column="created_by"),
            TransferTableSpec(table="ai_call_prompt_profile_version", owner_column="created_by"),
            TransferTableSpec(table="ai_call_outbound_rule", owner_column="created_by"),
        ),
    ),
    TransferModuleSpec(
        resource_code="reach:email",
        resource_name="邮件触达",
        inflight_checks=(
            InflightCheckSpec(
                tag="reach_running_email_task",
                label="运行中邮件任务",
                sql="""
                SELECT count(*) FROM reach_email_task
                WHERE tenant_id = :tenant_id
                  AND owner_id = :from_uid
                  AND status IN ('scheduled', 'running')
                """,
            ),
            InflightCheckSpec(
                tag="reach_sending_email_message",
                label="发送中邮件消息",
                sql="""
                SELECT count(*) FROM reach_email_message
                WHERE tenant_id = :tenant_id
                  AND owner_id = :from_uid
                  AND status IN ('pending', 'sending')
                """,
            ),
        ),
        before_transfer=_before_transfer_email,
        tables=(
            TransferTableSpec(table="reach_email_import", owner_column="owner_id"),
            TransferTableSpec(table="reach_email_task", owner_column="owner_id"),
            TransferTableSpec(table="reach_email_lead", owner_column="owner_id"),
            TransferTableSpec(table="reach_email_message", owner_column="owner_id"),
            TransferTableSpec(table="reach_email_attempt", owner_column="owner_id"),
            TransferTableSpec(table="reach_email_attachment", owner_column="owner_id"),
            TransferTableSpec(table="reach_email_version", owner_column="owner_id"),
            TransferTableSpec(table="reach_email_ai_job", owner_column="owner_id"),
            TransferTableSpec(table="reach_email_suppression", owner_column="owner_id"),
        ),
    ),
)

InternalTransferRouter = build_internal_transfer_router(
    db_dependency=transfer_db_getter,
    modules={module.resource_code: module for module in _MODULES},
    global_inflight_checks=_GLOBAL_INFLIGHT_CHECKS,
    secret_resolver=_resolve_transfer_secret,
    allowed_clients=_ALLOWED_CLIENTS,
)

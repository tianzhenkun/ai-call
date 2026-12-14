from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Protocol

from fastapi import status
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config.setting import Settings
from app.core.exceptions import CustomException
from app.services.ai_call.livekit_sip import (
    SipOutboundConfig,
    validate_sip_outbound_line_config,
)
from app.utils.id_util import generate_snowflake_id

from .sip_line_model import AiCallSipLineModel
from .sip_line_schema import (
    SipLineHealthOut,
    SipLineIn,
    SipLineOut,
    SipLineSnapshot,
)

DEFAULT_MARKER = "OUTBOUND"


def _now() -> datetime:
    return datetime.now(UTC)


class SipLinePreflightChecker(Protocol):
    async def check(self, config: SipOutboundConfig) -> None: ...


class LiveKitReadOnlyPreflightChecker:
    """只验证 LiveKit API 可访问，不创建 Room 或 SIP Participant。"""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    async def check(self, config: SipOutboundConfig) -> None:
        del config
        if not (
            self.settings.LIVEKIT_URL
            and self.settings.LIVEKIT_API_KEY
            and self.settings.LIVEKIT_API_SECRET
        ):
            raise RuntimeError("LiveKit API 配置不完整")

        from livekit import api

        async with api.LiveKitAPI(
            url=self.settings.LIVEKIT_URL,
            api_key=self.settings.LIVEKIT_API_KEY,
            api_secret=self.settings.LIVEKIT_API_SECRET,
        ) as livekit_api:
            await livekit_api.room.list_rooms(api.ListRoomsRequest(names=[]))


class SipLineService:
    def __init__(
        self,
        *,
        settings: Settings | None = None,
        preflight_checker: SipLinePreflightChecker | None = None,
    ) -> None:
        self.settings = settings or Settings()
        self.preflight_checker = preflight_checker or LiveKitReadOnlyPreflightChecker(
            self.settings
        )

    async def list_lines(
        self,
        db: AsyncSession,
        tenant_id: str,
        *,
        page_num: int,
        page_size: int,
    ) -> tuple[list[SipLineOut], int]:
        conditions = [
            AiCallSipLineModel.tenant_id == tenant_id,
            AiCallSipLineModel.deleted.is_(False),
        ]
        total = int(
            await db.scalar(select(func.count(AiCallSipLineModel.id)).where(*conditions))
            or 0
        )
        rows = (
            await db.scalars(
                select(AiCallSipLineModel)
                .where(*conditions)
                .order_by(AiCallSipLineModel.updated_at.desc(), AiCallSipLineModel.id)
                .offset((page_num - 1) * page_size)
                .limit(page_size)
            )
        ).all()
        if total > 0:
            return [self.line_out(row, readonly=False) for row in rows], total
        # 当前租户无自有线路时，回落展示平台共享池可用线路（只读）
        shared_conditions = [
            AiCallSipLineModel.trunk_scope == "PLATFORM_SHARED",
            AiCallSipLineModel.deleted.is_(False),
            AiCallSipLineModel.enabled.is_(True),
        ]
        shared_total = int(
            await db.scalar(select(func.count(AiCallSipLineModel.id)).where(*shared_conditions))
            or 0
        )
        shared_rows = (
            await db.scalars(
                select(AiCallSipLineModel)
                .where(*shared_conditions)
                .order_by(AiCallSipLineModel.updated_at.desc(), AiCallSipLineModel.id)
                .offset((page_num - 1) * page_size)
                .limit(page_size)
            )
        ).all()
        return [self.line_out(row, readonly=True) for row in shared_rows], shared_total

    async def get_accessible_line(
        self,
        db: AsyncSession,
        tenant_id: str,
        line_id: int,
    ) -> tuple[AiCallSipLineModel, bool]:
        line = await db.scalar(
            select(AiCallSipLineModel).where(
                AiCallSipLineModel.tenant_id == tenant_id,
                AiCallSipLineModel.id == line_id,
                AiCallSipLineModel.deleted.is_(False),
            )
        )
        if line is not None:
            return line, False
        shared = await db.scalar(
            select(AiCallSipLineModel).where(
                AiCallSipLineModel.id == line_id,
                AiCallSipLineModel.trunk_scope == "PLATFORM_SHARED",
                AiCallSipLineModel.deleted.is_(False),
                AiCallSipLineModel.enabled.is_(True),
            )
        )
        if shared is not None:
            return shared, True
        raise CustomException(
            msg="SIP 外呼线路不存在",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    async def get_line(
        self,
        db: AsyncSession,
        tenant_id: str,
        line_id: int,
    ) -> AiCallSipLineModel:
        line = await db.scalar(
            select(AiCallSipLineModel).where(
                AiCallSipLineModel.tenant_id == tenant_id,
                AiCallSipLineModel.id == line_id,
                AiCallSipLineModel.deleted.is_(False),
            )
        )
        if line is None:
            raise CustomException(
                msg="SIP 外呼线路不存在",
                status_code=status.HTTP_404_NOT_FOUND,
            )
        return line

    async def create_line(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        request: SipLineIn,
    ) -> AiCallSipLineModel:
        duplicate = await db.scalar(
            select(AiCallSipLineModel.id).where(
                AiCallSipLineModel.tenant_id == tenant_id,
                AiCallSipLineModel.line_code == request.line_code,
            )
        )
        if duplicate is not None:
            raise CustomException(
                msg="线路编码已存在",
                status_code=status.HTTP_409_CONFLICT,
            )
        await self._ensure_no_cross_tenant_trunk_conflict(
            db, tenant_id=tenant_id, trunk_id=request.trunk_id, caller_number=request.caller_number
        )
        now = _now()
        line = AiCallSipLineModel(
            id=generate_snowflake_id(),
            tenant_id=tenant_id,
            default_marker=None,
            health_status="UNKNOWN",
            health_message=None,
            last_checked_at=None,
            deleted=False,
            deleted_at=None,
            created_by=user_id,
            updated_by=user_id,
            created_at=now,
            updated_at=now,
            **request.model_dump(),
        )
        db.add(line)
        await db.flush()
        return line

    async def update_line(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        line_id: int,
        request: SipLineIn,
    ) -> AiCallSipLineModel:
        line = await self.get_line(db, tenant_id, line_id)
        if request.line_code != line.line_code:
            raise CustomException(
                msg="线路编码创建后不可修改",
                status_code=status.HTTP_409_CONFLICT,
            )
        if line.default_marker == DEFAULT_MARKER and not request.enabled:
            self._ensure_not_default(line)
        await self._ensure_no_cross_tenant_trunk_conflict(
            db,
            tenant_id=tenant_id,
            trunk_id=request.trunk_id,
            caller_number=request.caller_number,
            exclude_line_id=line.id,
        )
        for field, value in request.model_dump().items():
            setattr(line, field, value)
        line.health_status = "UNKNOWN"
        line.health_message = None
        line.last_checked_at = None
        line.updated_by = user_id
        line.updated_at = _now()
        await db.flush()
        return line

    async def set_default(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        line_id: int,
    ) -> AiCallSipLineModel:
        line = await self.get_line(db, tenant_id, line_id)
        if not line.enabled:
            raise CustomException(
                msg="停用线路不能设为默认线路",
                status_code=status.HTTP_409_CONFLICT,
            )
        await db.execute(
            select(AiCallSipLineModel.id)
            .where(
                AiCallSipLineModel.tenant_id == tenant_id,
                AiCallSipLineModel.deleted.is_(False),
            )
            .with_for_update()
        )
        await db.execute(
            update(AiCallSipLineModel)
            .where(
                AiCallSipLineModel.tenant_id == tenant_id,
                AiCallSipLineModel.default_marker == DEFAULT_MARKER,
                AiCallSipLineModel.id != line_id,
            )
            .values(default_marker=None, updated_by=user_id, updated_at=_now())
        )
        line.default_marker = DEFAULT_MARKER
        line.updated_by = user_id
        line.updated_at = _now()
        await db.flush()
        return line

    async def enable(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        line_id: int,
    ) -> AiCallSipLineModel:
        line = await self.get_line(db, tenant_id, line_id)
        line.enabled = True
        line.updated_by = user_id
        line.updated_at = _now()
        await db.flush()
        return line

    async def disable(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        line_id: int,
    ) -> AiCallSipLineModel:
        line = await self.get_line(db, tenant_id, line_id)
        self._ensure_not_default(line)
        line.enabled = False
        line.updated_by = user_id
        line.updated_at = _now()
        await db.flush()
        return line

    async def delete(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        line_id: int,
    ) -> None:
        line = await self.get_line(db, tenant_id, line_id)
        self._ensure_not_default(line)
        now = _now()
        line.deleted = True
        line.deleted_at = now
        line.updated_by = user_id
        line.updated_at = now
        await db.flush()

    async def resolve_default(
        self,
        db: AsyncSession,
        tenant_id: str,
        *,
        require_available: bool = True,
    ) -> AiCallSipLineModel:
        line = await db.scalar(
            select(AiCallSipLineModel).where(
                AiCallSipLineModel.tenant_id == tenant_id,
                AiCallSipLineModel.default_marker == DEFAULT_MARKER,
                AiCallSipLineModel.deleted.is_(False),
                AiCallSipLineModel.enabled.is_(True),
            )
        )
        if line is None:
            # 租户尚未配置独享线路时，自动回落到平台共享池默认外呼线路
            line = await db.scalar(
                select(AiCallSipLineModel)
                .where(
                    AiCallSipLineModel.trunk_scope == "PLATFORM_SHARED",
                    AiCallSipLineModel.default_marker == DEFAULT_MARKER,
                    AiCallSipLineModel.deleted.is_(False),
                    AiCallSipLineModel.enabled.is_(True),
                )
                .order_by(AiCallSipLineModel.updated_at.desc(), AiCallSipLineModel.id)
                .limit(1)
            )
        if line is None:
            raise CustomException(
                msg="当前租户没有可用的默认外呼线路",
                status_code=status.HTTP_409_CONFLICT,
            )
        if require_available and line.health_status != "AVAILABLE":
            message = line.health_message or {
                "UNKNOWN": "请先执行线路预检",
                "MISCONFIGURED": "默认外呼线路配置不完整",
                "UNAVAILABLE": "默认外呼线路当前不可用",
            }.get(line.health_status, "默认外呼线路当前不可用")
            raise CustomException(
                msg=message,
                status_code=status.HTTP_409_CONFLICT,
            )
        return line

    async def preflight(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        line_id: int,
        *,
        release_read_tx: bool = False,
    ) -> SipLineHealthOut:
        line = await self.get_line(db, tenant_id, line_id)
        checked_at = _now()
        config = self.to_sip_config(line)
        preflight = validate_sip_outbound_line_config(config)
        if not preflight.ok:
            health_status = "MISCONFIGURED"
            health_message = preflight.message or "SIP 线路配置不完整"
        else:
            # HTTP 路由入口传入 release_read_tx=True，在外部 LiveKit HTTP 探测前释放只读隐式事务
            if release_read_tx and db.in_transaction():
                await db.rollback()
            try:
                await self.preflight_checker.check(config)
            except Exception as exc:
                health_status = "UNAVAILABLE"
                health_message = self._safe_health_message(exc)
            else:
                health_status = "AVAILABLE"
                health_message = (
                    "基础配置有效，LiveKit API 可连接；"
                    "未验证运营商 SIP trunk、号码路由、振铃、媒体或真实通话"
                )
        if release_read_tx:
            line = await self.get_line(db, tenant_id, line_id)
        line.health_status = health_status
        line.health_message = health_message
        line.last_checked_at = checked_at
        line.updated_by = user_id
        line.updated_at = checked_at
        await db.flush()
        return SipLineHealthOut(
            line_id=str(line.id),
            health_status=line.health_status,
            health_message=line.health_message,
            last_checked_at=checked_at,
        )

    def snapshot(self, line: AiCallSipLineModel) -> SipLineSnapshot:
        return SipLineSnapshot(
            line_id=str(line.id),
            line_code=line.line_code,
            line_name=line.line_name,
            adapter_type=line.adapter_type,
            route_mode=line.route_mode,
            trunk_id=line.trunk_id,
            proxy_host=line.proxy_host,
            proxy_port=line.proxy_port,
            auth_mode=line.auth_mode,
            caller_number=line.caller_number,
            destination_country=line.destination_country,
            max_concurrency=line.max_concurrency,
            originate_timeout_seconds=line.originate_timeout_seconds,
        )

    def snapshot_json(self, line: AiCallSipLineModel) -> str:
        return json.dumps(
            self.snapshot(line).model_dump(mode="json", by_alias=True),
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )

    def line_out(self, line: AiCallSipLineModel, *, readonly: bool = False) -> SipLineOut:
        return SipLineOut(
            **self.snapshot(line).model_dump(),
            description=line.description,
            unit_price=line.unit_price,
            purpose=line.purpose,
            expires_at=line.expires_at,
            enabled=line.enabled,
            is_default=line.default_marker == DEFAULT_MARKER,
            health_status=line.health_status,
            health_message=line.health_message,
            last_checked_at=line.last_checked_at,
            managed_by=getattr(line, "managed_by", "PLATFORM") or "PLATFORM",
            trunk_scope=getattr(line, "trunk_scope", "TENANT_DEDICATED") or "TENANT_DEDICATED",
            global_max_concurrency=getattr(line, "global_max_concurrency", None),
            readonly=readonly,
            created_at=line.created_at,
            updated_at=line.updated_at,
        )

    async def _ensure_no_cross_tenant_trunk_conflict(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        trunk_id: str | None,
        caller_number: str | None,
        exclude_line_id: int | None = None,
    ) -> None:
        _ = caller_number
        if trunk_id:
            stmt = select(AiCallSipLineModel.id).where(
                AiCallSipLineModel.tenant_id != tenant_id,
                AiCallSipLineModel.trunk_id == trunk_id,
                AiCallSipLineModel.trunk_scope != "PLATFORM_SHARED",
                AiCallSipLineModel.deleted.is_(False),
            )
            if exclude_line_id is not None:
                stmt = stmt.where(AiCallSipLineModel.id != exclude_line_id)
            if await db.scalar(stmt.limit(1)) is not None:
                raise CustomException(
                    msg="该 SIP Trunk 已被其他租户独享占用",
                    status_code=status.HTTP_409_CONFLICT,
                )

    def to_sip_config(
        self,
        line: AiCallSipLineModel | SipLineSnapshot,
    ) -> SipOutboundConfig:
        trunk_hostname = ""
        if line.route_mode == "inline_hostname" and line.proxy_host and line.proxy_port:
            trunk_hostname = f"{line.proxy_host}:{line.proxy_port}"
        return SipOutboundConfig(
            enabled=self.settings.AI_CALL_SIP_OUTBOUND_ENABLED,
            allowed_callee_prefixes=self.settings.AI_CALL_SIP_ALLOWED_CALLEE_PREFIXES,
            default_ringing_timeout_seconds=line.originate_timeout_seconds,
            max_ringing_timeout_seconds=self.settings.AI_CALL_SIP_MAX_RINGING_TIMEOUT_SECONDS,
            max_call_duration_seconds=self.settings.AI_CALL_SIP_MAX_CALL_DURATION_SECONDS,
            trunk_id=line.trunk_id or "",
            trunk_hostname=trunk_hostname,
            destination_country=line.destination_country,
            auth_username="",
            auth_password="",
            caller_number=line.caller_number,
            signaling_port=self.settings.SIP_SIGNALING_PORT,
            rtp_range=self.settings.SIP_RTP_RANGE,
            public_ip=self.settings.SIP_PUBLIC_IP,
            use_external_ip=self.settings.SIP_USE_EXTERNAL_IP,
        )

    @staticmethod
    def _ensure_not_default(line: AiCallSipLineModel) -> None:
        if line.default_marker == DEFAULT_MARKER:
            raise CustomException(
                msg="请先指定其他默认线路，再停用或删除当前线路",
                status_code=status.HTTP_409_CONFLICT,
            )

    @staticmethod
    def _safe_health_message(exc: Exception) -> str:
        return f"LiveKit API 连接失败（{exc.__class__.__name__}）"

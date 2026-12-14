from datetime import datetime
from typing import Any

from lingchen_sdk.auth import (
    AssetWritePolicy,
    BillingOwner,
    DataViewContext,
)
from lingchen_sdk.auth import (
    assert_writable as sdk_assert_writable,
)
from lingchen_sdk.auth import (
    can_write_record as sdk_can_write_record,
)
from lingchen_sdk.sqlalchemy import readable_owner_clause as sdk_readable_owner_clause
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import false, true
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.v1.system.user.model import UserModel


class AuthSchema(BaseModel):
    """权限认证模型（对齐平台多租户 BillingOwner / DataView / DataScope 契约）"""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    user: UserModel | None = Field(default=None, description="用户信息")
    permissions: frozenset[str] = Field(
        default_factory=frozenset,
        description="当前用户权限标识集合",
    )
    check_data_scope: bool = Field(default=True, description="是否检查数据权限")
    db: AsyncSession = Field(description="数据库会话")
    platform_tenant_id: str | None = Field(default=None, description="平台原始租户ID")
    credit_owner_type: str = Field(default="USER", description="算力扣费归属类型（USER 或 TENANT）")
    tenant_admin_level: str | None = Field(
        default=None, description="租户管理员级别（OWNER / SUB_ADMIN / NONE）"
    )
    data_view: DataViewContext | None = Field(
        default=None, description="Gateway 签名裁决数据视角"
    )

    @property
    def effective_platform_tenant_id(self) -> str:
        if self.platform_tenant_id and self.platform_tenant_id.strip():
            return self.platform_tenant_id.strip()
        if self.user is not None and getattr(self.user, "tenant_id", None):
            return str(self.user.tenant_id).strip()
        return ""

    @property
    def billing_owner(self) -> BillingOwner:
        owner_type = (self.credit_owner_type or "USER").strip().upper()
        if owner_type == "TENANT":
            tenant_id = self.effective_platform_tenant_id
            if tenant_id:
                return BillingOwner(owner_type="TENANT", owner_id=tenant_id)
        user_id = str(self.user.user_id) if self.user is not None and self.user.user_id is not None else "0"
        return BillingOwner(owner_type="USER", owner_id=user_id)

    @property
    def is_platform_admin(self) -> bool:
        if self.user is None:
            return False
        return bool(self.user.is_superuser and self.effective_platform_tenant_id == "000000")

    @property
    def is_tenant_admin(self) -> bool:
        if self.is_platform_admin:
            return True
        if self.data_view is not None and self.data_view.is_tenant_admin:
            return True
        level = (self.tenant_admin_level or "").strip().upper()
        if level in {"OWNER", "SUB_ADMIN"}:
            return True
        return not self.permissions.isdisjoint({"ai_call:agent:tenant_manage", "*:*:*"})

    def is_tenant_scope(
        self, resource_code: str, *, respect_global_self_view: bool = True
    ) -> bool:
        if self.is_platform_admin:
            return True
        if self.data_view is None:
            return False
        return self.data_view.is_tenant_scope(
            resource_code, respect_global_self_view=respect_global_self_view
        )

    def owner_filter(
        self,
        column: Any,
        resource_code: str,
        *,
        respect_global_self_view: bool = True,
        owner_type: str = "int",
        filter_owner_id: str | int | None = None,
    ) -> Any:
        if self.data_view is not None:
            return sdk_readable_owner_clause(
                column,
                resource_code=resource_code,
                ctx=self.data_view,
                respect_global_self_view=respect_global_self_view,
                owner_type=owner_type,
                filter_owner_id=filter_owner_id,
            )
        # 未携带/未验签 DataView 头时，默认 Fail-Closed 回落至本人数据
        if self.user is None or self.user.user_id is None:
            return false()
        uid = int(self.user.user_id) if owner_type == "int" else str(self.user.user_id)
        if filter_owner_id is not None:
            req_uid = int(filter_owner_id) if owner_type == "int" else str(filter_owner_id)
            if req_uid != uid:
                return false()
        return column == uid if column is not None else true()

    def can_write_record(
        self,
        record_owner_id: int | str | None,
        *,
        policy: AssetWritePolicy = AssetWritePolicy.PERSONAL_WORKFLOW,
        resource_code: str | None = None,
    ) -> bool:
        if self.is_platform_admin:
            return True
        if self.data_view is not None:
            return sdk_can_write_record(
                record_owner_id,
                ctx=self.data_view,
                resource_code=resource_code,
                policy=policy,
            )
        if policy == AssetWritePolicy.SHARED_LIBRARY and self.is_tenant_admin:
            return True
        if record_owner_id is None:
            return self.is_tenant_admin
        if self.user is None or self.user.user_id is None:
            return False
        return str(record_owner_id) == str(self.user.user_id)

    def assert_writable(
        self,
        record_owner_id: int | str | None,
        *,
        policy: AssetWritePolicy = AssetWritePolicy.PERSONAL_WORKFLOW,
        resource_code: str | None = None,
        action: str = "修改",
        resource_label: str = "记录",
    ) -> None:
        if self.is_platform_admin:
            return
        message = f"仅归属人或管理员可{action}该{resource_label}"
        if self.data_view is not None:
            sdk_assert_writable(
                record_owner_id,
                ctx=self.data_view,
                resource_code=resource_code,
                policy=policy,
                message=message,
            )
            return
        if not self.can_write_record(record_owner_id, policy=policy, resource_code=resource_code):
            from lingchen_sdk.auth import CrossOwnerWriteError

            raise CrossOwnerWriteError(message)


class JWTPayloadSchema(BaseModel):
    """JWT载荷模型"""

    sub: str = Field(..., description="用户登录信息")
    is_refresh: bool = Field(default=False, description="是否刷新token")
    exp: datetime | int = Field(..., description="过期时间")

    @model_validator(mode="after")
    def validate_fields(self):
        if not self.sub or len(self.sub.strip()) == 0:
            raise ValueError("会话编号不能为空")
        return self


class JWTOutSchema(BaseModel):
    """JWT响应模型"""

    model_config = ConfigDict(from_attributes=True)

    access_token: str = Field(..., min_length=1, description="访问token")
    refresh_token: str = Field(..., min_length=1, description="刷新token")
    token_type: str = Field(default="Bearer", description="token类型")
    expires_in: int = Field(..., gt=0, description="过期时间(秒)")


class RefreshTokenPayloadSchema(BaseModel):
    """刷新Token载荷模型"""

    refresh_token: str = Field(..., min_length=1, description="刷新token")


class LogoutPayloadSchema(BaseModel):
    """退出登录载荷模型"""

    token: str = Field(..., min_length=1, description="token")


class CaptchaOutSchema(BaseModel):
    """验证码响应模型"""

    model_config = ConfigDict(from_attributes=True)

    enable: bool = Field(default=True, description="是否启用验证码")
    key: str = Field(..., min_length=1, description="验证码唯一标识")
    img_base: str = Field(..., min_length=1, description="Base64编码的验证码图片")


class AutoLoginUserSchema(BaseModel):
    """免登录用户信息模型"""

    model_config = ConfigDict(from_attributes=True)

    id: int = Field(..., description="用户ID")
    username: str = Field(..., description="用户名")
    name: str = Field(..., description="用户姓名")
    avatar: str | None = Field(default=None, description="头像")


class AutoLoginTokenSchema(BaseModel):
    """免登录Token响应模型"""

    model_config = ConfigDict(from_attributes=True)

    token: str = Field(..., description="免登录Token")
    user: AutoLoginUserSchema = Field(..., description="用户信息")

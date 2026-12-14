"""Reach 后台异步任务订阅授权准入闸门（默认 fail_closed=True 防止到期/异常放行运营商外呼）。"""

from __future__ import annotations

import os
from functools import lru_cache

from lingchen_sdk.auth import EntitlementGate

from app.config.setting import settings


def _resolve_billing_base_url() -> str:
    return (
        settings.LINGCHEN_BILLING_BASE_URL
        or settings.LINGCHEN_SUBSCRIPTION_BASE_URL
        or os.getenv("LINGCHEN_BILLING_BASE_URL")
        or os.getenv("LINGCHEN_SUBSCRIPTION_BASE_URL")
        or ""
    ).strip()


def _resolve_internal_secret() -> str | None:
    secret = (
        settings.LINGCHEN_INTERNAL_DATA_VIEW_SECRET
        or os.getenv("LINGCHEN_INTERNAL_DATA_VIEW_SECRET")
        or os.getenv("LINGCHEN_DATA_VIEW_SECRET")
        or ""
    ).strip()
    return secret or None


@lru_cache(maxsize=1)
def get_reach_entitlement_gate() -> EntitlementGate:
    """获取 Reach 后台 Worker 订阅授权门禁。

    当未配置 base_url（如本地纯单元测试或离线环境）时，SDK 自动按无门禁放行；
    一旦配置了平台计费/订阅中心 base_url，默认 fail_closed=True，确保外部订阅中心
    不可达或超时时暂停外呼/发邮件并等待重试，杜绝白打运营商电话。
    """
    return EntitlementGate(
        base_url=_resolve_billing_base_url(),
        secret=_resolve_internal_secret(),
        cache_ttl_seconds=30.0,
        fail_closed=True,
    )

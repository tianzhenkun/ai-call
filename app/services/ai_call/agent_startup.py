"""启动阶段的错误分类。只在模型初始化阶段重试，不重放房间和外呼操作。"""

from __future__ import annotations

import asyncio
import re
import ssl
from collections.abc import Callable
from contextlib import suppress
from typing import TYPE_CHECKING

from websockets.exceptions import ConnectionClosed, InvalidStatus

from app.core.logger import log

if TYPE_CHECKING:
    from app.services.ai_call.agent_runner import RealtimeProviderProtocol
    from app.services.ai_call.providers.aliyun_qwen_realtime import QwenRealtimeSessionConfig


class AgentStartupError(RuntimeError):
    def __init__(self, code: str, *, before_media: bool = False):
        super().__init__(code)
        self.code = code
        self.before_media = before_media


def safe_id(value: object) -> str:
    text = str(value or "")
    return (
        text
        if re.fullmatch(r"[a-zA-Z0-9_.:-]{1,96}", text) and not text.startswith(("sk-", "eyJ"))
        else "-"
    )


class SessionRejected(AgentStartupError):
    def __init__(self, event: dict):
        detail = event.get("error")
        detail = detail if isinstance(detail, dict) else {}
        self.provider_code = safe_id(detail.get("code") or detail.get("type") or event.get("code"))
        self.request_id = safe_id(
            detail.get("request_id") or event.get("request_id") or event.get("event_id")
        )
        super().__init__("AI_SESSION_REJECTED", before_media=True)


def failure_code(exc: Exception) -> str:
    if isinstance(exc, AgentStartupError):
        return exc.code
    if isinstance(exc, InvalidStatus):
        return (
            "AI_MODEL_AUTH_FAILED"
            if exc.response.status_code in (401, 403)
            else "AI_MODEL_HANDSHAKE_FAILED"
        )
    if isinstance(exc, TimeoutError):
        return "AI_START_TIMEOUT"
    if isinstance(exc, (ConnectionClosed, ConnectionError, EOFError)):
        return "AI_MODEL_DISCONNECTED"
    return "AI_START_FAILED"


def _transient(exc: Exception) -> bool:
    if isinstance(exc, ConnectionClosed):
        return exc.rcvd is None or exc.rcvd.code in {1001, 1011, 1012, 1013}
    if isinstance(exc, InvalidStatus):
        return exc.response.status_code in {502, 503, 504}
    return isinstance(exc, (ConnectionError, TimeoutError, EOFError)) and not isinstance(
        exc, ssl.SSLError
    )


async def initialize_sip_model(
    call_id: str,
    factory: Callable[[], RealtimeProviderProtocol],
    config: QwenRealtimeSessionConfig,
    on_connected: Callable[[], None],
) -> RealtimeProviderProtocol:
    # 留出入会、发布音轨和提交状态的时间。外层仍受当前 owner 的剩余租约约束。
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 7.0
    for attempt in (1, 2):
        phase = "provider_factory"
        provider = None
        started = loop.time()
        try:
            provider = factory()
            phase = "connect"
            async with asyncio.timeout_at(deadline):
                await provider.connect()
                on_connected()
                log.info(
                    "AI startup call={} phase=connected attempt={} elapsed_ms={}",
                    call_id,
                    attempt,
                    int((loop.time() - started) * 1000),
                )
                phase = "session_update"
                await provider.update_session(config)
            log.info(
                "AI startup call={} phase=session_confirmed attempt={} elapsed_ms={}",
                call_id,
                attempt,
                int((loop.time() - started) * 1000),
            )
            return provider
        except BaseException as exc:
            if provider is not None:
                with suppress(Exception):
                    async with asyncio.timeout(1):
                        await provider.close()
            if not isinstance(exc, Exception):
                raise
            retry = (
                attempt == 1
                and phase in {"connect", "session_update"}
                and _transient(exc)
                and loop.time() + 1 < deadline
            )
            diagnostics = getattr(provider, "response_diagnostics", {})
            code = failure_code(exc)
            log.warning(
                "AI startup call={} phase={} attempt={} elapsed_ms={} code={} error_type={} "
                "model={} session_id={} http_status={} close_code={} provider_code={} request_id={} retry={}",
                call_id,
                phase,
                attempt,
                int((loop.time() - started) * 1000),
                code,
                type(exc).__name__,
                safe_id(getattr(provider, "model", None)),
                safe_id(diagnostics.get("sessionId") if isinstance(diagnostics, dict) else None),
                getattr(getattr(exc, "response", None), "status_code", None),
                getattr(getattr(exc, "rcvd", None), "code", None),
                safe_id(getattr(exc, "provider_code", None)),
                safe_id(getattr(exc, "request_id", None)),
                retry,
            )
            if not retry:
                raise AgentStartupError(code, before_media=True) from exc
            await asyncio.sleep(0.15)

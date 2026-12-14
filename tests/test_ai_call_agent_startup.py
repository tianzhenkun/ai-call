"""本地复现模型握手中断，所有连接只使用 loopback 或测试替身。"""

import asyncio
import json
from unittest.mock import AsyncMock, Mock

import pytest
from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response

from app.services.ai_call.agent_runner import RealtimeCallAgentRunner
from app.services.ai_call.agent_startup import (
    AgentStartupError,
    SessionRejected,
    initialize_sip_model,
)
from app.services.ai_call.event_store import InMemoryEventStore
from app.services.ai_call.providers.aliyun_qwen_realtime import AliyunQwenRealtimeProvider
from app.services.ai_call.session_registry import (
    CallSession,
    CallSessionStatus,
    InMemorySessionRegistry,
)

pytestmark = pytest.mark.anyio


class LocalAudio:
    def __init__(self):
        self.start = AsyncMock()
        self.close = AsyncMock()

    async def receive_audio_frames(self, call_id):
        await asyncio.Event().wait()
        yield


@pytest.mark.parametrize("fault", ["recover", "disconnect", "reject", "publish"])
async def test_sip_agent_session_lifecycle(fault):
    requests = []
    providers = []

    async def endpoint(ws):
        requests.append(json.loads(await ws.recv())["type"])
        await ws.send('{"type":"session.created","session":{"id":"test-session"}}')
        if fault == "disconnect" or (fault == "recover" and len(requests) == 1):
            ws.transport.abort()  # 对端未发送 close frame
            return
        if fault == "reject":
            await ws.send(
                '{"type":"error","error":{"code":"InvalidParameter","message":"private"}}'
            )
            return
        await ws.send('{"type":"session.updated"}')
        await ws.wait_closed()

    async with serve(endpoint, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]

        def factory(_):
            provider = AliyunQwenRealtimeProvider(
                f"ws://127.0.0.1:{port}",
                "stub",
                "qwen3.5-omni-flash-realtime",
            )
            providers.append(provider)
            return provider

        registry = InMemorySessionRegistry()
        session = CallSession(
            call_id="call-test",
            room_name="room-test",
            participant_identity="caller-test",
            entry_type="outbound",
            status=CallSessionStatus.READY,
            effective_config={
                "prompt": "test",
                "voice": "Tina",
                "vad_type": "server_vad",
                "vad_threshold": 0.5,
                "vad_silence_duration_ms": 800,
            },
        )
        registry.add(session)
        audio = LocalAudio()
        runner = RealtimeCallAgentRunner(
            factory, registry, InMemoryEventStore(), audio_transport=audio
        )
        if fault == "publish":
            audio.start.side_effect = RuntimeError("publish failed")
        try:
            if fault == "recover":
                await runner.start(session)
                await asyncio.sleep(0)
                assert runner.ready_for_sip(session.call_id)
                assert not providers[0].is_session_open()
                await providers[-1].close()
            else:
                with pytest.raises(AgentStartupError) as error:
                    await runner.start(session)
                assert (
                    error.value.code
                    == {
                        "disconnect": "AI_MODEL_DISCONNECTED",
                        "reject": "AI_SESSION_REJECTED",
                        "publish": "AI_MEDIA_FAILED",
                    }[fault]
                )
                assert error.value.before_media is (fault != "publish")
                if fault == "reject":
                    assert isinstance(error.value.__cause__, SessionRejected)
                    assert error.value.__cause__.provider_code == "InvalidParameter"
                    assert "private" not in str(error.value.__cause__)
            assert not runner.ready_for_sip(session.call_id)
            assert requests == ["session.update"] * (2 if fault in {"recover", "disconnect"} else 1)
            assert len(providers) == len(requests)
            assert providers[-1].response_diagnostics["sessionId"] == "test-session"
            assert audio.start.await_count == (1 if fault in {"publish", "recover"} else 0)
        finally:
            await runner.stop(session.call_id)
        assert all(not provider.is_session_open() for provider in providers)
        audio.close.assert_awaited_once_with(session.call_id)


@pytest.mark.parametrize("status", [401, 403])
async def test_auth_failure_is_not_retried(status):
    provider = AsyncMock()
    provider.connect.side_effect = InvalidStatus(Response(status, "Unauthorized", Headers()))
    factory = Mock(return_value=provider)
    with pytest.raises(AgentStartupError, match="AI_MODEL_AUTH_FAILED"):
        await initialize_sip_model("call-test", factory, Mock(), Mock())
    factory.assert_called_once()
    provider.close.assert_awaited_once()
    provider.update_session.assert_not_awaited()


async def test_timeout_stops_after_one_fresh_connection_retry():
    providers = [AsyncMock(), AsyncMock()]
    for provider in providers:
        provider.connect.side_effect = TimeoutError()
    factory = Mock(side_effect=providers)
    with pytest.raises(AgentStartupError, match="AI_START_TIMEOUT"):
        await initialize_sip_model("call-test", factory, Mock(), Mock())
    assert factory.call_count == 2
    for provider in providers:
        provider.close.assert_awaited_once()
        provider.update_session.assert_not_awaited()


async def test_cancel_during_model_start_closes_socket_and_propagates():
    provider = AsyncMock()
    provider.update_session.side_effect = asyncio.CancelledError()
    factory = Mock(return_value=provider)
    with pytest.raises(asyncio.CancelledError):
        await initialize_sip_model("call-test", factory, Mock(), Mock())
    factory.assert_called_once()
    provider.close.assert_awaited_once()

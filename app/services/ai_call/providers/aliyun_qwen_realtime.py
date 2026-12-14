from __future__ import annotations

import asyncio
import base64
import inspect
import json
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol
from urllib.parse import urlencode

from app.services.ai_call.agent_startup import SessionRejected
from app.services.ai_call.providers.base import ProviderEvent
from app.services.ai_call.realtime_model import resolve_realtime_url
from app.services.ai_call.session_registry import KNOWLEDGE_FOCUS


class QwenWebSocketProtocol(Protocol):
    def is_open(self) -> bool: ...

    async def send_json(self, payload: dict[str, Any]) -> None: ...

    async def receive_json(self) -> dict[str, Any]: ...

    async def close(self) -> None: ...


WebSocketFactory = Callable[[str, dict[str, str]], Awaitable[QwenWebSocketProtocol]]

QWEN_SERVER_EVENT_MAPPING = {
    "session.created": "model_session_started",
    "session.updated": "model_session_updated",
    "conversation.item.created": "conversation_item_created",
    "input_audio_buffer.committed": "input_audio_committed",
    "input_audio_buffer.cleared": "input_audio_cleared",
    "input_audio_buffer.speech_started": "user_speech_started",
    "input_audio_buffer.speech_stopped": "user_speech_stopped",
    "conversation.item.input_audio_transcription.delta": "user_transcript_delta",
    "conversation.item.input_audio_transcription.completed": "user_transcript_done",
    "conversation.item.input_audio_transcription.failed": "user_transcript_failed",
    "conversation.item.ambient_audio_transcription.delta": "ambient_transcript_delta",
    "conversation.item.ambient_audio_transcription.completed": "ambient_transcript_done",
    "response.created": "model_response_started",
    "response.audio.delta": "model_audio_delta",
    "response.audio.done": "model_audio_done",
    "response.audio_transcript.delta": "ai_transcript_delta",
    "response.audio_transcript.done": "ai_transcript_done",
    "response.text.delta": "model_text_delta",
    "response.text.done": "model_text_done",
    "response.done": "model_response_done",
    "error": "model_error",
}


SCHEDULE_CALL_END_TOOL = {
    "type": "function",
    "function": {
        "name": "schedule_call_end",
        "description": (
            "仅当上下文明确表明通话已适合结束时，用于安排当前通话在最后一句回复播放完成后结束。"
            "先调用并等待工具确认，再按工具结果告别；此工具不创建回访任务，也不安排顾问。"
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "reason": {
                    "type": "string",
                    "description": (
                        "结束原因。customer_end 表示用户侧明确不再继续；"
                        "task_completed 表示当前业务目标已完成且无需继续追问；"
                        "policy_limit 表示已连续三个有效轮次偏离当前业务。"
                        "voicemail 仅用于 REACH 外呼已听到明确的自动留言提示，必须同时提交 evidence_quote。"
                    ),
                    "enum": ["customer_end", "task_completed", "policy_limit", "voicemail"],
                },
                "evidence_quote": {
                    "type": "string",
                    "description": "判定语音信箱时听到的客户侧自动留言提示原话；其他结束原因不填写。",
                },
            },
            "required": ["reason"],
        },
    },
}


REQUEST_HANDOFF_TOOL = {
    "type": "function",
    "function": {
        "name": "request_handoff",
                "description": (
                    "客户明确要求人工，或业务需要人工继续处理时使用。询问产品、演示或联系方法"
                    "不等于要求人工；联系对象有歧义时先结合上下文澄清。业务升级须等待客户确认，"
                    "工具调用不代表转接已经开始，必须按工具返回结果继续对话。"
                ),
        "parameters": {
            "type": "object",
            "properties": {
                "reason": {
                    "type": "string",
                    "description": (
                        "转人工原因。customer_request 表示用户侧明确要求人工接入；"
                        "business_escalation 表示当前问题需要人工继续处理。"
                    ),
                    "enum": ["customer_request", "business_escalation"],
                },
            },
            "required": ["reason"],
        },
    },
}


SEARCH_SCENE_KNOWLEDGE_TOOL = {
    "type": "function",
    "function": {
        "name": "search_scene_knowledge",
        "description": (
            "客户询问当前产品或服务的 FAQ、价格、政策、案例、周期或具体参数时，"
            "查询本次任务已冻结的知识证据。只传客户当前问题，不要添加租户、任务或版本。"
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "客户需要核实的当前业务问题，最多 500 个字符。",
                },
            },
            "required": ["query"],
            "additionalProperties": False,
        },
    },
}


REPORT_CALL_ANSWER_TOOL = {
    "type": "function",
    "function": {
        "name": "report_call_answer",
        "description": "记录外呼接听依据。明确自动留言提示报 voicemail；客户针对本通对话作出明确回应报 human。仅内部记录，不向客户播报判断。",
        "parameters": {
            "type": "object",
            "properties": {
                "answer_type": {"type": "string", "enum": ["human", "voicemail"]},
                "evidence_quote": {"type": "string", "description": "刚听到的完整客户回应或自动留言提示原话，最多200字。"},
                "context_quote": {"type": "string", "description": "human 时引用该客户回应之前你实际说过的相关话语，最多200字；voicemail 时为空。"},
            },
            "required": ["answer_type", "evidence_quote", "context_quote"],
            "additionalProperties": False,
        },
    },
}


DEFAULT_REALTIME_TOOLS = [SCHEDULE_CALL_END_TOOL, REQUEST_HANDOFF_TOOL]
SPOKEN_KNOWLEDGE_TOOL = {
    "type": "function",
    "function": {
        "name": "search_scene_knowledge",
        "description": "仅补查当前产品摘要未说明的事实。摘要已能回答时直接回复；即时转人工使用 request_handoff。",
        "parameters": {
            "type": "object", "additionalProperties": False, "required": ["query", "topic", "focus"],
            "properties": {
                "query": {"type": "string", "description": "保留客户的口头问法及明确说出的产品名。"},
                "focus": {"type": "string", "enum": list(KNOWLEDGE_FOCUS), "description": "客户最关心哪类事实。问谁来做、机器会不会包办、什么时候要人出面，选职责分工。"},
                "topic": {"type": "string", "description": "用业务术语重述客户要区分的角色、具体动作和条件。比如“东西删错还能捞回来吗”对应“误删除数据 恢复条件”。不要只写笼统的流程名称。"},
            },
        },
    },
}
QWEN_WEBSOCKET_PING_INTERVAL_SECONDS = 20.0
QWEN_WEBSOCKET_PING_TIMEOUT_SECONDS = 120.0
# 转人工会等待模型连接关闭；握手超时后由 websockets 终止 TCP，避免阻塞业务提示。
QWEN_WEBSOCKET_CLOSE_TIMEOUT_SECONDS = 1.5
QWEN_SESSION_UPDATE_TIMEOUT_SECONDS = 5.0


@dataclass(frozen=True, slots=True)
class QwenRealtimeSessionConfig:
    voice: str
    instructions: str
    vad_type: str
    vad_threshold: float
    vad_silence_duration_ms: int
    input_audio_language: str = "zh"
    vad_create_response: bool = False
    vad_interrupt_response: bool = False
    temperature: float = 0.7
    tools: list[dict[str, Any]] = field(default_factory=list)
    modalities: tuple[str, ...] = ("text", "audio")


def build_session_update_event(config: QwenRealtimeSessionConfig) -> dict[str, Any]:
    session: dict[str, Any] = {
        "modalities": list(config.modalities),
        "voice": config.voice,
        "input_audio_format": "pcm",
        "output_audio_format": "pcm",
        "input_audio_transcription": {
            "language": config.input_audio_language,
        },
        "instructions": config.instructions,
        "turn_detection": {
            "type": config.vad_type,
            "threshold": config.vad_threshold,
            "silence_duration_ms": config.vad_silence_duration_ms,
            "create_response": config.vad_create_response,
            "interrupt_response": config.vad_interrupt_response,
        },
        "temperature": config.temperature,
    }
    if config.tools:
        session["tools"] = config.tools
    if config.vad_type == "smart_turn":
        # 智能轮次由供应商控制，不发送仅适用于 server_vad 的参数或关闭开关。
        session["turn_detection"] = {"type": "smart_turn"}

    return {
        "type": "session.update",
        "session": session,
    }


def map_qwen_server_event(event: dict[str, Any]) -> str | None:
    event_type = event.get("type")
    if not isinstance(event_type, str):
        return None
    return QWEN_SERVER_EVENT_MAPPING.get(event_type)


def build_unmapped_provider_event(event: dict[str, Any]) -> ProviderEvent:
    raw_type = event.get("type")
    return ProviderEvent(
        type="provider_event_unmapped",
        payload={
            "rawType": raw_type if isinstance(raw_type, str) else None,
            "raw": sanitize_qwen_event_payload(event),
        },
    )


def sanitize_qwen_event_payload(payload: Any) -> Any:
    if isinstance(payload, dict):
        return {str(key): _sanitize_qwen_value(str(key), value) for key, value in payload.items()}
    if isinstance(payload, list):
        return [sanitize_qwen_event_payload(value) for value in payload]
    if isinstance(payload, str):
        return _truncate_payload_string(payload)
    return payload


def _sanitize_qwen_value(key: str, value: Any) -> Any:
    key_lower = key.lower()
    if any(
        sensitive in key_lower
        for sensitive in ("authorization", "token", "api_key", "apikey", "secret", "password")
    ):
        return "<redacted>"
    if key_lower in {"audio"}:
        return "<redacted_audio>"
    if key_lower == "delta" and isinstance(value, str) and len(value) > 512:
        return "<redacted_large_delta>"
    return sanitize_qwen_event_payload(value)


def _truncate_payload_string(value: str, max_length: int = 500) -> str:
    if len(value) <= max_length:
        return value
    return f"{value[:max_length]}...<truncated:{len(value)}>"


class AliyunQwenRealtimeProvider:
    def __init__(
        self,
        realtime_url: str,
        api_key: str,
        model: str,
        websocket_factory: WebSocketFactory | None = None,
        workspace_realtime_url: str = "",
    ) -> None:
        self.realtime_url = resolve_realtime_url(model, realtime_url, workspace_realtime_url).rstrip("?")
        self.api_key = api_key
        self.model = model
        self.websocket_factory = websocket_factory or _default_websocket_factory
        self._websocket: QwenWebSocketProtocol | None = None
        self._emitted_tool_call_ids: set[str] = set()
        self._session_events: deque[dict[str, Any]] = deque()
        self.response_diagnostics: dict[str, Any] = {}

    def is_session_open(self) -> bool:
        return bool(
            self.response_diagnostics.get("sessionUpdatedAt")
            and self._websocket is not None
            and self._websocket.is_open()
        )

    async def connect(self) -> None:
        self.response_diagnostics.pop("sessionUpdatedAt", None)
        self.response_diagnostics.pop("sessionId", None)
        self._websocket = await self.websocket_factory(
            self._build_connect_url(),
            {"Authorization": f"Bearer {self.api_key}"},
        )
        self._emitted_tool_call_ids.clear()
        self._session_events.clear()

    async def update_session(self, config: QwenRealtimeSessionConfig) -> None:
        # 初始化先于事件消费者启动；确认配置生效后才允许调用方发送音频或回复。
        # 保留握手事件，后续仍由 receive_events 按原顺序交给 Runner 记录。
        async with asyncio.timeout(QWEN_SESSION_UPDATE_TIMEOUT_SECONDS):
            await self._send(build_session_update_event(config))
            while True:
                try:
                    payload = await self._require_websocket().receive_json()
                except StopAsyncIteration as exc:
                    raise RuntimeError("Qwen 连接在 session.updated 确认前结束") from exc
                self._session_events.append(payload)
                # 握手期间断连时事件消费者尚未启动，提前保留排查用的会话标识。
                if payload.get("type") == "session.created":
                    self.response_diagnostics["sessionId"] = (payload.get("session") or {}).get("id")
                if payload.get("type") == "error":
                    raise SessionRejected(payload)
                if payload.get("type") == "session.updated":
                    self.response_diagnostics["sessionUpdatedAt"] = datetime.now(timezone.utc).isoformat()
                    return

    async def send_audio(self, pcm_frame: bytes) -> None:
        await self._send({
            "type": "input_audio_buffer.append",
            "audio": base64.b64encode(pcm_frame).decode("ascii"),
        })

    async def create_response(self, input_text: str | None = None) -> None:
        if input_text:
            await self._send({
                "type": "conversation.item.create",
                "item": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": input_text}],
                },
            })
        await self._send({"type": "response.create"})

    async def submit_tool_result(self, tool_call_id: str, output: str) -> None:
        await self._send({
            "type": "conversation.item.create",
            "item": {
                "type": "function_call_output",
                "call_id": tool_call_id,
                "output": output,
            },
        })

    async def cancel_response(self) -> None:
        await self._send({"type": "response.cancel"})

    async def clear_input_audio(self) -> None:
        await self._send({"type": "input_audio_buffer.clear"})

    async def receive_events(self) -> AsyncIterator[ProviderEvent]:
        websocket = self._require_websocket()
        while True:
            try:
                payload = self._session_events.popleft() if self._session_events else await websocket.receive_json()
            except StopAsyncIteration:
                return
            received_at = datetime.now(timezone.utc).isoformat()
            raw_type = payload.get("type")
            self.response_diagnostics.update({"lastRawType": raw_type, "lastRawReceivedAt": received_at})
            if raw_type == "session.created":
                self.response_diagnostics["sessionId"] = (payload.get("session") or {}).get("id")
            if raw_type == "response.created":
                self.response_diagnostics["responseId"] = (payload.get("response") or {}).get("id")
                self.response_diagnostics["rawAudioDeltas"] = 0
                self.response_diagnostics["rawTextDeltas"] = 0
            if raw_type in {"response.audio.delta", "response.audio_transcript.delta", "response.text.delta"}:
                key = "rawAudioDeltas" if raw_type == "response.audio.delta" else "rawTextDeltas"
                self.response_diagnostics[key] = self.response_diagnostics.get(key, 0) + 1
                self.response_diagnostics["lastRawOutputAt"] = received_at
            if raw_type == "response.function_call_arguments.done":
                # 参数生成完成不代表工具项已完成；取消的回复仍可能产生此事件。
                continue
            event_type = map_qwen_server_event(payload)
            tool_payload: dict[str, Any] | None = None
            if raw_type == "response.output_item.done":
                item = payload.get("item")
                if isinstance(item, dict) and item.get("type") == "function_call":
                    if item.get("status") != "completed":
                        continue
                    tool_payload = {**item}
                    if "response_id" in payload:
                        tool_payload["response_id"] = payload["response_id"]
            if tool_payload is not None:
                tool_call_id = tool_payload.get("call_id")
                if isinstance(tool_call_id, str):
                    if tool_call_id in self._emitted_tool_call_ids:
                        continue
                    self._emitted_tool_call_ids.add(tool_call_id)
                yield ProviderEvent(type="tool_call_done", payload=tool_payload)
                continue
            if event_type is not None:
                yield ProviderEvent(type=event_type, payload=payload)
            else:
                yield build_unmapped_provider_event(payload)

    async def close(self) -> None:
        if self._websocket is None:
            return
        await self._websocket.close()
        self._websocket = None

    async def _send(self, payload: dict[str, Any]) -> None:
        kind = payload.get("type")
        if kind in {"response.create", "response.cancel"}:
            self.response_diagnostics[f"{kind}AttemptAt"] = datetime.now(timezone.utc).isoformat()
        await self._require_websocket().send_json(payload)
        if kind in {"response.create", "response.cancel"}:
            self.response_diagnostics[f"{kind}SentAt"] = datetime.now(timezone.utc).isoformat()

    def _require_websocket(self) -> QwenWebSocketProtocol:
        if self._websocket is None:
            raise RuntimeError("Qwen Realtime provider is not connected")
        return self._websocket

    def _build_connect_url(self) -> str:
        separator = "&" if "?" in self.realtime_url else "?"
        return f"{self.realtime_url}{separator}{urlencode({'model': self.model})}"


async def _default_websocket_factory(
    url: str,
    headers: dict[str, str],
) -> QwenWebSocketProtocol:
    try:
        import websockets
    except ImportError as exc:
        raise RuntimeError("缺少 websockets 依赖，无法连接 Qwen Realtime WebSocket") from exc

    connect_kwargs: dict[str, Any] = {
        "additional_headers": headers,
        "ping_interval": QWEN_WEBSOCKET_PING_INTERVAL_SECONDS,
        "ping_timeout": QWEN_WEBSOCKET_PING_TIMEOUT_SECONDS,
        "close_timeout": QWEN_WEBSOCKET_CLOSE_TIMEOUT_SECONDS,
    }
    try:
        if "proxy" in inspect.signature(websockets.connect).parameters:
            connect_kwargs["proxy"] = None
    except (TypeError, ValueError):
        pass

    try:
        websocket = await websockets.connect(url, **connect_kwargs)
    except TypeError:
        connect_kwargs.pop("additional_headers", None)
        connect_kwargs["extra_headers"] = headers
        websocket = await websockets.connect(url, **connect_kwargs)
    return _WebsocketsJsonConnection(websocket)


class _WebsocketsJsonConnection:
    def __init__(self, websocket: Any) -> None:
        self.websocket = websocket

    def is_open(self) -> bool:
        from websockets.protocol import State
        return self.websocket.state == State.OPEN

    async def send_json(self, payload: dict[str, Any]) -> None:
        await self.websocket.send(json.dumps(payload, ensure_ascii=False))

    async def receive_json(self) -> dict[str, Any]:
        message = await self.websocket.recv()
        if isinstance(message, bytes):
            message = message.decode("utf-8")
        data = json.loads(message)
        if not isinstance(data, dict):
            raise ValueError("Qwen Realtime WebSocket 返回了非对象 JSON")
        return data

    async def close(self) -> None:
        await self.websocket.close()

"""Reach AI 多租户商业化接入专项回归测试。"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from lingchen_sdk.auth import (
    AssetWritePolicy,
    BillingOwner,
    CrossOwnerWriteError,
    EntitlementInactiveError,
    verify_data_view_headers,
)
from lingchen_sdk.auth.data_view import canonicalize_scopes, sign_data_view
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.api.v1.ai_call.crud import AiCallRecordRepository
from app.api.v1.ai_call.model import AiCallRecordModel
from app.api.v1.ai_call.outbound.sip_line_model import AiCallSipLineModel
from app.api.v1.ai_call.outbound.sip_line_service import SipLineService
from app.api.v1.system.auth.schema import AuthSchema
from app.api.v1.system.user.model import UserModel
from app.core.base_model import MappedBase
from app.core.dependencies import _enforce_entitlement_status, _subject_permissions
from app.services.ai_call.agent_runner import RealtimeCallAgentRunner
from app.services.ai_call.credit_metering import ReachCreditUsageOutboxModel
from app.services.ai_call.credit_postpaid import _scope
from app.services.ai_call.livekit_egress import LiveKitEgressManager
from app.services.reach_email.credit import dispatch_email_refund


@pytest.mark.anyio
async def test_auth_schema_billing_owner_and_write_guard():
    user = UserModel()
    user.user_id = 1001
    user.user_name = "alice"
    user.nick_name = "Alice"
    user.tenant_id = "20000130"

    ts = int(time.time())
    scopes_str = canonicalize_scopes({"reach:knowledge": "TENANT", "reach:task": "SELF"})
    sig = sign_data_view(
        secret="test-secret-0123456789",
        tenant_id="20000130",
        user_id="1001",
        product_code="reach",
        effective_view="ALL",
        canonical_scopes=scopes_str,
        timestamp_seconds=ts,
        entitlement_status="ACTIVE",
    )
    dv = verify_data_view_headers(
        {
            "X-LC-Data-View": "ALL",
            "X-LC-Data-Scopes": scopes_str,
            "X-LC-Data-View-Ts": str(ts),
            "X-LC-Data-View-Sig": sig,
            "X-LC-Entitlement-Status": "ACTIVE",
        },
        tenant_id="20000130",
        user_id="1001",
        product_code="reach",
        secret="test-secret-0123456789",
        tenant_admin_level="NONE",
    )
    auth = AuthSchema(
        db=AsyncMock(spec=AsyncSession),
        user=user,
        platform_tenant_id="20000130",
        credit_owner_type="TENANT",
        tenant_admin_level="NONE",
        data_view=dv,
    )

    assert auth.billing_owner == BillingOwner(owner_type="TENANT", owner_id="20000130")
    assert auth.is_tenant_scope("reach:knowledge", respect_global_self_view=False) is True
    assert auth.is_tenant_scope("reach:task") is False
    assert auth.can_write_record(1001, policy=AssetWritePolicy.PERSONAL_WORKFLOW) is True
    assert auth.can_write_record(2002, policy=AssetWritePolicy.PERSONAL_WORKFLOW) is False
    with pytest.raises(CrossOwnerWriteError):
        auth.assert_writable(2002, policy=AssetWritePolicy.PERSONAL_WORKFLOW)


def test_entitlement_grace_readonly_enforced():
    write_req = SimpleNamespace(method="POST", url=SimpleNamespace(path="/ai-call/outbound-tasks"))
    read_post_req = SimpleNamespace(
        method="POST", url=SimpleNamespace(path="/ai-call/records/billing/query")
    )
    read_get_req = SimpleNamespace(method="GET", url=SimpleNamespace(path="/ai-call/outbound-tasks"))

    _enforce_entitlement_status(
        read_get_req, tenant_id="20000130", product_code="reach", entitlement_status="GRACE_READONLY"
    )
    _enforce_entitlement_status(
        read_post_req, tenant_id="20000130", product_code="reach", entitlement_status="GRACE_READONLY"
    )
    with pytest.raises(EntitlementInactiveError) as exc_info:
        _enforce_entitlement_status(
            write_req, tenant_id="20000130", product_code="reach", entitlement_status="GRACE_READONLY"
        )
    assert exc_info.value.status == "GRACE_READONLY"


@pytest.mark.anyio
async def test_sip_line_shared_pool_fallback_and_cross_tenant_callee_isolation():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(
            lambda sync_conn: MappedBase.metadata.create_all(
                sync_conn,
                tables=[AiCallSipLineModel.__table__, AiCallRecordModel.__table__],
            )
        )
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    now = datetime.now(timezone.utc)
    async with session_factory() as db:
        db.add(
            AiCallSipLineModel(
                id=10001,
                tenant_id="000000",
                line_code="platform-default",
                line_name="平台共享外呼线路",
                enabled=True,
                default_marker="OUTBOUND",
                adapter_type="livekit_sip",
                route_mode="inline_hostname",
                proxy_host="47.94.86.132",
                proxy_port=5089,
                auth_mode="ip_allowlist",
                managed_by="PLATFORM",
                trunk_scope="PLATFORM_SHARED",
                global_max_concurrency=5,
                caller_number="6008860812",
                destination_country="CN",
                max_concurrency=2,
                originate_timeout_seconds=45,
                health_status="AVAILABLE",
                deleted=False,
                created_by=1,
                updated_by=1,
                created_at=now,
                updated_at=now,
            )
        )
        # 租户 A 正在呼叫手机号 hash_x
        db.add(
            AiCallRecordModel(
                id=20001,
                tenant_id="tenant_a",
                created_by=101,
                call_id="call_a_1",
                entry_type="sip_outbound",
                room_name="ai-call-call_a_1",
                participant_identity="sip-call_a_1",
                callee_phone_number_hash="sha256:same_phone",
                callee_phone_number_masked="138****0001",
                status="connected",
                started_at=now,
            )
        )
        await db.commit()

    async with session_factory() as db:
        svc = SipLineService()
        # 新租户 20000130 无自有线路，自动回落平台共享池
        resolved = await svc.resolve_default(db, "20000130")
        assert resolved.id == 10001
        assert resolved.trunk_scope == "PLATFORM_SHARED"

        lines, total = await svc.list_lines(db, "20000130", page_num=1, page_size=20)
        assert total == 1
        assert lines[0].readonly is True

        # 跨租户被叫防重拨严格按 tenant_id 隔离：租户 A 命中，租户 B 不冲突也不泄露
        repo = AiCallRecordRepository(db)
        hit_a = await repo.get_active_sip_record_by_callee_hash(
            callee_phone_number_hash="sha256:same_phone",
            active_statuses={"connected"},
            tenant_id="tenant_a",
        )
        hit_b = await repo.get_active_sip_record_by_callee_hash(
            callee_phone_number_hash="sha256:same_phone",
            active_statuses={"connected"},
            tenant_id="tenant_b",
        )
        assert hit_a is not None and hit_a.call_id == "call_a_1"
        assert hit_b is None

    await engine.dispose()


def test_postpaid_scope_uses_dynamic_owner_type_and_recording_prefix_isolates_tenant():
    event = ReachCreditUsageOutboxModel(
        tenant_id="20000130",
        owner_type="TENANT",
        owner_id="20000130",
        product_code="reach",
        scenario_code="reach_outbound_call",
        meter_item_code="connected_call_seconds",
        quantity=Decimal("10"),
        source_id="call_1",
        idempotency_key="reach:call:1",
        occurred_at=datetime.now(timezone.utc),
        payload_json="{}",
        created_at=datetime.now(timezone.utc),
        updated_at=datetime.now(timezone.utc),
    )
    scope = _scope(event)
    assert scope["ownerType"] == "TENANT"
    assert scope["ownerId"] == "20000130"

    egress = LiveKitEgressManager(
        livekit_url="ws://127.0.0.1:7880",
        api_key="k",
        api_secret="s",
        timeout_seconds=2.0,
        object_prefix="ai-call/recordings",
        file_type="MP3",
        participant_file_type="OGG",
    )
    assert egress.build_object_name("call_99", tenant_id="20000130") == "ai-call/recordings/20000130/call_99.mp3"
    assert (
        egress.build_participant_object_name(
            call_id="call_99",
            track_role="customer",
            participant_identity="sip-call_99",
            tenant_id="20000130",
        )
        == "ai-call/recordings/20000130/tracks/call_99/customer-sip-call_99.ogg"
    )


def test_agent_runner_omits_handoff_tool_when_workbench_disabled(monkeypatch):
    from app.config.setting import settings as app_settings

    monkeypatch.setattr(app_settings, "AI_CALL_HUMAN_WORKBENCH_ENABLED", False)
    runner = RealtimeCallAgentRunner.__new__(RealtimeCallAgentRunner)
    runner.handoff_prompt_constraint_enabled = True
    runner.knowledge_search_service = None
    runner.qwen_smart_turn_eval = False

    session = SimpleNamespace(
        entry_type="sip_outbound",
        effective_config={"prompt": "你好", "voice": "Tina"},
        participant_identity="sip-call-1",
        knowledge_context=None,
    )
    def _tool_name(tool: dict) -> str | None:
        return tool.get("name") or (tool.get("function") or {}).get("name")

    cfg_disabled = runner._session_config(session)
    assert all(_tool_name(t) != "request_handoff" for t in cfg_disabled.tools)

    # 单任务显式启用人工坐席时，动态恢复注册
    session_override = SimpleNamespace(
        entry_type="sip_outbound",
        effective_config={"prompt": "你好", "voice": "Tina", "handoff_enabled": True},
        participant_identity="sip-call-1",
        knowledge_context=None,
    )
    cfg_enabled = runner._session_config(session_override)
    assert any(_tool_name(t) == "request_handoff" for t in cfg_enabled.tools)


@pytest.mark.anyio
async def test_email_refund_persists_updated_receipt():
    before_receipt = {
        "admissionId": "adm-1",
        "admissionKey": "reach:email:admission:m1",
        "sourceId": "m1",
        "productCode": "reach",
        "scenarioCode": "reach_email_send",
        "meterItemCode": "email_sent",
        "chargingMode": "POSTPAID",
        "meteringEnabled": True,
        "policyVersion": "v1",
        "pricingVersion": "v1",
        "pricingSnapshot": '{"pricingMode":"FIXED","unitQuantity":1,"unitPoints":1}',
        "status": "COMPLETED",
        "chargeOrderId": "ord-1",
        "chargeStatus": "SETTLED",
        "billedPoints": "1",
        "settledPoints": "1",
        "outstandingPoints": "0",
        "refundedPoints": "0",
    }
    after_receipt = {
        **before_receipt,
        "chargeStatus": "REFUNDED",
        "settledPoints": "0",
        "refundedPoints": "1",
    }
    calls = []

    class FakeClient:
        async def post(self, path, payload):
            calls.append(path)
            if path.endswith("/query"):
                return [before_receipt] if len(calls) == 1 else [after_receipt]
            return after_receipt

    admission = {
        "admissionKey": "reach:email:admission:m1",
        "receipt": before_receipt,
        "refundRequest": {
            "chargeOrderId": "ord-1",
            "idempotencyKey": "reach:email:refund:m1",
        },
    }
    payload = {
        "tenantId": "20000130",
        "ownerType": "TENANT",
        "ownerId": "20000130",
        "productCode": "reach",
        "scenarioCode": "reach_email_send",
        "meterItemCode": "email_sent",
        "sourceId": "m1",
    }
    status_out, updated_json = await dispatch_email_refund(
        FakeClient(), payload, json.dumps(admission)
    )
    assert status_out == "waived"
    saved = json.loads(updated_json)["receipt"]
    assert saved["chargeStatus"] == "REFUNDED"
    assert saved["refundedPoints"] == "1"


def test_subject_permissions_accepts_frozen_tuple_from_sdk_0_2_0():
    # SDK 0.2.0 PlatformTokenVerifier 将 JWT claims 中的 list 冻结为 tuple
    perms = _subject_permissions({"permissions": ("ai_call:statistics:view", " ai_call:prompt:manage ", "")})
    assert perms == frozenset({"ai_call:statistics:view", "ai_call:prompt:manage"})
    assert _subject_permissions({"permissions": ["ai_call:knowledge:view"]}) == frozenset({"ai_call:knowledge:view"})
    assert _subject_permissions({"permissions": "not-a-collection"}) == frozenset()


@pytest.mark.anyio
async def test_billing_queries_detach_outbox_before_rollback_no_missing_greenlet():
    """回归：AsyncSession.rollback() 会 expire ORM 对象，查账前必须转为纯值快照避免 MissingGreenlet。"""
    from app.api.v1.ai_call.model import AiCallFollowUpTaskModel
    from app.api.v1.ai_call.outbound.rule_task_model import (
        AiCallOutboundAttemptModel,
        AiCallOutboundTargetModel,
        AiCallOutboundTaskModel,
    )
    from app.services.ai_call.billing_read import (
        query_call_billing,
        query_email_message_billing,
        query_email_task_billing,
    )
    from app.services.ai_call.task_billing import query_task_billing
    from app.services.reach_email.models import Message, Task
    from app.services.reach_email.service import EmailService

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(MappedBase.metadata.create_all)

    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    now = datetime.now(timezone.utc)
    call_receipt = {
        "admissionId": "2113962028058607617",
        "admissionKey": "reach:admission:372351837260611584",
        "sourceId": "call_372351837269000192",
        "productCode": "reach",
        "scenarioCode": "reach_outbound_call",
        "meterItemCode": "connected_call_seconds",
        "chargingMode": "POSTPAID",
        "meteringEnabled": True,
        "policyVersion": "3",
        "pricingVersion": "v20261020224659",
        "pricingSnapshot": '{"pricingMode":"LINEAR","unitQuantity":60,"unitPoints":3}',
        "status": "COMPLETED",
        "chargeOrderId": "2113962747067170817",
        "chargeStatus": "SETTLED",
        "billedPoints": "9.0000",
        "settledPoints": "9.0000",
        "outstandingPoints": "0.0000",
        "refundedPoints": "0.0000",
    }
    email_receipt = {
        "admissionId": "adm-email-1",
        "admissionKey": "reach:email:admission:m-1",
        "sourceId": "m-1",
        "productCode": "reach",
        "scenarioCode": "reach_email_send",
        "meterItemCode": "email_sent",
        "chargingMode": "POSTPAID",
        "meteringEnabled": True,
        "policyVersion": "1",
        "pricingVersion": "v1",
        "pricingSnapshot": '{"pricingMode":"FIXED","unitQuantity":1,"unitPoints":1}',
        "status": "COMPLETED",
        "chargeOrderId": "ord-email-1",
        "chargeStatus": "SETTLED",
        "billedPoints": "1.0000",
        "settledPoints": "1.0000",
        "outstandingPoints": "0.0000",
        "refundedPoints": "0.0000",
    }

    async with session_factory() as db:
        db.add(
            AiCallOutboundTaskModel(
                id=372351452458385408,
                tenant_id="20000130",
                validation_id=8001,
                idempotency_key="idem-task-1",
                request_fingerprint="fp-1",
                task_name="mine geo 产品大模型外呼",
                task_mode="batch",
                answer_mode="linphone",
                status="COMPLETED",
                execution_mode="immediate",
                prompt_name="GEO 产品介绍",
                scene_code="geo_intro",
                voice="Tina",
                rule_id=7001,
                rule_name="默认规则",
                rule_summary="默认规则",
                config_snapshot_json="{}",
                created_by=2108044830615089154,
                created_at=now,
                updated_at=now,
            )
        )
        db.add(
            AiCallOutboundTargetModel(
                id=9001,
                tenant_id="20000130",
                task_id=372351452458385408,
                validation_id=8001,
                source_validation_row_id=8101,
                source_row_number=1,
                phone_number="18621786899",
                customer_name="沈怀波",
                status="COMPLETED",
                created_at=now,
                updated_at=now,
            )
        )
        db.add(
            AiCallRecordModel(
                id=101,
                tenant_id="20000130",
                created_by=2108044830615089154,
                call_id="call_372351837269000192",
                business_type="outbound_attempt",
                business_id="372351837260611584",
                entry_type="sip_outbound",
                room_name="room-1",
                participant_identity="sip-1",
                status="completed",
                started_at=now,
            )
        )
        db.add(
            AiCallOutboundAttemptModel(
                id=372351837260611584,
                tenant_id="20000130",
                task_id=372351452458385408,
                target_id=9001,
                attempt_no=1,
                call_id="call_372351837269000192",
                dialer_type="owner_runtime",
                status="COMPLETED",
                started_at=now,
                created_at=now,
                updated_at=now,
            )
        )
        db.add(
            ReachCreditUsageOutboxModel(
                id=501,
                tenant_id="20000130",
                owner_type="USER",
                owner_id="2112373342419365890",
                product_code="reach",
                scenario_code="reach_outbound_call",
                meter_item_code="connected_call_seconds",
                source_id="call_372351837269000192",
                idempotency_key="reach:call:372351837260611584",
                quantity=Decimal("137.088"),
                occurred_at=now,
                payload_json="{}",
                admission_json=json.dumps(
                    {
                        "admissionKey": "reach:admission:372351837260611584",
                        "billingTenantId": "960001",
                        "receipt": call_receipt,
                        "requested": True,
                    }
                ),
                status="sent",
                next_attempt_at=now,
                created_at=now,
                updated_at=now,
            )
        )
        db.add(
            Task(
                id="t-1",
                tenant_id="20000130",
                owner_id="2108044830615089154",
                name="邮件任务1",
                import_id="imp-1",
                settings="{}",
                status="ended",
            )
        )
        db.add(
            Message(
                id="m-1",
                tenant_id="20000130",
                owner_id="2108044830615089154",
                task_id="t-1",
                direction="outbound",
                kind="initial",
                status="accepted",
                dedup_key="dedup-1",
                message_id="<m-1@example.com>",
                from_email="a@example.com",
                to_email="b@example.com",
                subject="Hello",
                html="<p>Hi</p>",
                attempt_count=1,
            )
        )
        db.add(
            ReachCreditUsageOutboxModel(
                id=502,
                tenant_id="20000130",
                owner_type="USER",
                owner_id="2112373342419365890",
                product_code="reach",
                scenario_code="reach_email_send",
                meter_item_code="email_sent",
                source_id="m-1",
                idempotency_key="reach:email:m-1",
                quantity=Decimal("1"),
                occurred_at=now,
                payload_json="{}",
                admission_json=json.dumps(
                    {
                        "admissionKey": "reach:email:admission:m-1",
                        "billingTenantId": "960001",
                        "receipt": email_receipt,
                        "requested": True,
                    }
                ),
                status="sent",
                next_attempt_at=now,
                created_at=now,
                updated_at=now,
            )
        )
        await db.commit()

    posted_payloads: list[dict] = []

    class FakeBillingClient:
        async def post(self, path: str, payload: dict):
            posted_payloads.append(payload)
            if payload["scenarioCode"] == "reach_outbound_call":
                return [call_receipt]
            return [email_receipt]

    client = FakeBillingClient()

    # 1. query_call_billing（个人视角 + 团队视角）
    async with session_factory() as db:
        call_res = await query_call_billing(
            db,
            tenant_id="20000130",
            user_id=2108044830615089154,
            call_ids=["call_372351837269000192"],
            client=client,
        )
        assert call_res["call_372351837269000192"].settled_points == Decimal("9.0000")
        assert call_res["call_372351837269000192"].confirmed_count == 1
        team_res = await query_call_billing(
            db,
            tenant_id="20000130",
            user_id=None,
            call_ids=["call_372351837269000192"],
            client=client,
        )
        assert team_res["call_372351837269000192"].settled_points == Decimal("9.0000")

    # 2. query_task_billing
    async with session_factory() as db:
        task_stub = SimpleNamespace(tenant_id="20000130", id=372351452458385408)
        task_res = await query_task_billing(db, task=task_stub, client=client)
        assert task_res.settled_points == Decimal("9.0000")
        assert task_res.confirmed_call_count == 1

    # 3. query_email_task_billing & query_email_message_billing
    async with session_factory() as db:
        email_svc = EmailService(db, "20000130", "2108044830615089154", None, None)
        etask_res = await query_email_task_billing(email_svc, task_ids=["t-1"], client=client)
        assert etask_res["t-1"].settled_points == Decimal("1.0000")
        emsg_res = await query_email_message_billing(email_svc, message_ids=["m-1"], client=client)
        assert emsg_res["m-1"].settled_points == Decimal("1.0000")

    assert len(posted_payloads) == 5
    assert all(p["tenantId"] == "960001" for p in posted_payloads)
    await engine.dispose()

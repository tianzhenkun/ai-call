"""公共变量的租户、保存、引用保护和单号外呼合同。"""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import select
from test_ai_call_outbound_rule_task import (
    _create_task_request,
    _rule_payload,
    _seed_references,
    _validation_config,
)
from test_ai_call_outbound_rule_task import (
    database as task_database,
)
from test_ai_call_phase_b4_prompt_config import b4_service as prompt_fixture

from app.api.v1.ai_call.controller import AiCallRouter, ai_call_db_getter, get_prompt_manager
from app.api.v1.ai_call.model import AiCallPromptProfileModel as Profile
from app.api.v1.ai_call.outbound.rule_task_model import AiCallOutboundTargetModel as Target
from app.api.v1.ai_call.outbound.rule_task_schema import SingleValidationRequest
from app.api.v1.ai_call.outbound.rule_task_service import OutboundRuleTaskService
from app.api.v1.ai_call.schema import PromptVariableWriteRequest
from app.core.exceptions import CustomException
from app.services.ai_call.prompt_variables import change_library, get_library

pytestmark = pytest.mark.anyio
b4_service = prompt_fixture
database = task_database


async def write(db, revision, key=None, label=None, *, old=None, auth=None):
    item = (
        PromptVariableWriteRequest(key=key, label=label, expected_revision=revision)
        if key
        else None
    )
    return await change_library(
        db, "tenant-a", 12, revision=revision, old_key=old, variable=item, authorize=auth or Mock()
    )


async def test_library_http_contract(b4_service):
    _, repo, *_ = b4_service
    app = FastAPI()
    app.include_router(AiCallRouter, prefix="/reach-api/v1")
    auth = SimpleNamespace(
        user=SimpleNamespace(tenant_id="tenant-a", user_id=12),
        data_view=object(),
        assert_writable=Mock(),
    )
    app.dependency_overrides[get_prompt_manager] = lambda: auth
    app.dependency_overrides[ai_call_db_getter] = lambda: repo.db
    path = "/reach-api/v1/ai-call/prompt-variables"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.get(path)).json()["data"]["revision"] == 0
        data = {"expectedRevision": 0, "key": "city", "label": "城市"}
        assert (await client.post(path, json=data)).json()["data"]["revision"] == 1
        response = await client.put(
            path + "/city", json={**data, "expectedRevision": 1, "key": "region"}
        )
        assert response.json()["data"]["items"][-1]["key"] == "region"
        deleted = await client.delete(path + "/region", params={"expectedRevision": 2})
        assert deleted.json()["data"]["revision"] == 3
        assert auth.assert_writable.call_count == 2
        assert auth.assert_writable.call_args.args == (12,)


async def test_recheck_after_validation_when_scene_fields_change(database):
    prompt_id, _ = await _seed_references(database)
    service = OutboundRuleTaskService(database)
    async with database() as db:
        rule = await service.create_rule(db, "tenant-a", 10, _rule_payload())
        request = SingleValidationRequest.model_validate(
            _validation_config(
                task_mode="single", rule_id=rule.id, prompt_id=prompt_id, answer_mode="web"
            )
        )
        validation = await service.validate_single(db, "tenant-a", 10, request)
        prompt = await db.get(Profile, prompt_id)
        prompt.prompt_text = "{{city}}"
        await db.commit()
        with pytest.raises(CustomException, match="请重新校验名单"):
            await service.create_task(
                db,
                "tenant-a",
                10,
                "测试",
                "changed-fields",
                _create_task_request(request.config_dict(), validation.id),
            )
        await db.rollback()
        assert await db.scalar(select(Target)) is None


async def test_library_persists_independently_and_checks_owner_and_revision(b4_service):
    _, repo, *_ = b4_service
    db = repo.db
    initial = await get_library(db, "tenant-a")
    assert [v["key"] for v in initial["items"]] == ["customerName", "phone"]
    await write(db, 0, "company", "企业")
    await db.commit()
    assert (await get_library(db, "tenant-a"))["items"][-1]["key"] == "company"
    assert await get_library(db, "tenant-b") == initial
    with pytest.raises(CustomException, match="公共变量已更新"):
        await write(db, 0, old="company")
    for key, label in [("city", "企业"), ("phone", "手机"), ("apiKey", "密钥"), ("lineId", "线路")]:
        with pytest.raises(CustomException):
            await write(db, 1, key, label)
    with pytest.raises(CustomException, match="系统变量"):
        await write(db, 1, old="phone")
    auth = Mock(side_effect=CustomException(msg="禁止修改", status_code=403))
    with pytest.raises(CustomException, match="禁止修改"):
        await write(db, 1, old="company", auth=auth)
    auth.assert_called_once_with(12)
    await write(db, 1, "firm", "公司", old="company")
    assert (await write(db, 2, old="firm"))["items"] == initial["items"]


async def test_shared_references_module_save_and_frozen_versions(b4_service):
    service, repo, *_ = b4_service
    db = repo.db
    await write(db, 0, "company", "企业")
    await write(db, 1, "city", "城市")
    base = {
        "prompt_text": "介绍产品",
        "opening_message": "你好{{company}}",
        "variables": [{"key": "company", "label": "错误名称"}, {"key": "city", "label": "城市"}],
    }
    a, b = [
        await service.create_prompt_profile(tenant_id="tenant-a", values={**base, "name": name})
        for name in ("A", "B")
    ]
    assert a["variables"] == [{"key": "company", "label": "企业"}]
    assert (await get_library(db, "tenant-a"))["items"][2]["scenes"] == ["A", "B"]
    for key in ("corp", None):
        with pytest.raises(CustomException, match="A、B"):
            await write(db, 2, key, "公司", old="company")
    await write(db, 2, "company", "公司", old="company")
    assert (await service.get_prompt_profile(tenant_id="tenant-a", profile_id=int(a["id"])))[
        "variables"
    ] == a["variables"]
    changed = await service.save_prompt_profile_module(
        tenant_id="tenant-a",
        profile_id=int(a["id"]),
        values={
            "module": "productInfo",
            "product_info": "{{city}}",
            "expected_revision": a["editRevision"],
            "variables": [{"key": "city", "label": "城市"}],
        },
    )
    assert changed["variables"] == [
        {"key": "city", "label": "城市"},
        {"key": "company", "label": "公司"},
    ]
    for scene in (changed, b):
        await service.save_prompt_profile_module(
            tenant_id="tenant-a",
            profile_id=int(scene["id"]),
            values={
                "module": "opening",
                "opening_message": "您好",
                "expected_revision": scene["editRevision"],
            },
        )
    await write(db, 3, old="company")
    with pytest.raises(CustomException, match="公共变量不存在"):
        await service.create_prompt_profile(tenant_id="tenant-a", values={**base, "name": "C"})


async def test_legacy_variable_migration_does_not_resurrect_deleted_entries(b4_service):
    service, repo, *_ = b4_service
    db = repo.db
    scene = await service.create_prompt_profile(
        tenant_id="tenant-a",
        values={"name": "老场景", "opening_message": "你好", "prompt_text": "介绍产品"},
    )
    profile = await db.get(Profile, int(scene["id"]))
    profile.variables_json = json.dumps([
        {"key": "name", "label": "客户名称"},
        {"key": "firm", "label": "公司"},
    ])
    await db.commit()
    library = await get_library(db, "tenant-a")
    assert len({item["label"] for item in library["items"]}) == 4
    await write(db, 0, old="firm")
    await db.commit()
    assert "firm" not in [item["key"] for item in (await get_library(db, "tenant-a"))["items"]]


@pytest.mark.parametrize("mode", ["web", "linphone"])
async def test_single_dynamic_fields_and_task_snapshot(database, mode):
    prompt_id, _ = await _seed_references(database)
    service = OutboundRuleTaskService(database)
    async with database() as db:
        rule = await service.create_rule(db, "tenant-a", 10, _rule_payload())
        prompt = await db.get(Profile, prompt_id)
        prompt.prompt_text = "{{company}} {{phone}} {{customerName}}"
        prompt.variables_json = json.dumps([{"key": "company", "label": "公司"}])
        await db.commit()
        phone = "19900001001"
        config = _validation_config(
            task_mode="single",
            rule_id=rule.id,
            prompt_id=prompt_id,
            answer_mode=mode,
            phone_number=phone,
            customer_name="客户",
        )
        with pytest.raises(CustomException, match="请填写变量"):
            await service.validate_single(
                db, "tenant-a", 10, SingleValidationRequest.model_validate(config)
            )
        params = {"company": "公司甲"}
        if mode == "web":
            params["phone"] = phone
        request = SingleValidationRequest.model_validate({**config, "businessParams": params})
        validation = await service.validate_single(db, "tenant-a", 10, request)
        await db.commit()
        task, _ = await service.create_task(
            db,
            "tenant-a",
            10,
            "测试",
            "custom-task",
            _create_task_request(request.config_dict(), validation.id),
        )
        target = await db.scalar(select(Target).where(Target.task_id == task.id))
        assert json.loads(target.business_params_json) == {
            "company": "公司甲",
            "phone": phone,
            "customerName": "客户",
        }
        prompt.prompt_text = "新话术"
        assert "{{company}}" in json.loads(task.config_snapshot_json)["prompt"]["promptText"]

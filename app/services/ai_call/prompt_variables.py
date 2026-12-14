"""租户公共变量。场景和任务仅存实际使用的定义快照。"""

import json
import re
from collections import defaultdict
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from app.api.v1.ai_call.model import AiCallPromptProfileModel as Profile
from app.api.v1.ai_call.model import AiCallPromptVariableLibraryModel as Library
from app.core.exceptions import CustomException
from app.services.ai_call.exceptions import AiCallError
from app.services.ai_call.prompt_config import validate_business_params

BUILTINS = {"customerName": "客户名称", "phone": "手机号"}
TOKEN = re.compile(r"\{\{([A-Za-z][A-Za-z0-9_]*)\}\}")
RESERVED = {"targetId", "attemptNo", "lineId", "lineCode", "constructor", "prototype"}


def referenced_keys(opening_message, product_info, prompt_text):
    return set(
        TOKEN.findall("\n".join((opening_message or "", product_info or "", prompt_text or "")))
    )


def profile_keys(profile):
    return referenced_keys(profile.opening_message, profile.product_info, profile.prompt_text)


def check_params(params):
    try:
        validate_business_params(params)
    except AiCallError as exc:
        raise CustomException(msg=exc.msg, status_code=400) from exc


def _profiles(tenant_id):
    return select(Profile).where(Profile.tenant_id == tenant_id, Profile.deleted_at.is_(None))


async def _legacy(db, tenant_id):
    # 同 key 沿用最近更新场景的表头。异 key 同名时保留标识并区分展示名。
    rows = await db.execute(
        _profiles(tenant_id)
        .with_only_columns(Profile.variables_json, Profile.created_by)
        .order_by(Profile.updated_at.desc(), Profile.id.desc())
    )
    result = {}
    labels = set(BUILTINS.values())
    for raw, owner in rows:
        for item in json.loads(raw or "[]"):
            key = item["key"]
            if key in BUILTINS or key in result:
                continue
            label = item["label"].strip()
            if label in labels:
                suffix = f"（{key}）"
                label = label[: 100 - len(suffix)] + suffix
                n = 1
                while label in labels:
                    label = f"{key}_{n}"
                    n += 1
            labels.add(label)
            result[key] = {"label": label, "owner": owner}
    return result


async def _load(db, tenant_id, *, lock):
    stmt = (
        select(Library)
        .where(Library.tenant_id == tenant_id)
        .execution_options(populate_existing=True)
    )
    if lock:
        stmt = stmt.with_for_update()
    row = await db.scalar(stmt)
    if row is None:
        legacy = await _legacy(db, tenant_id)
        if not lock:
            return None, legacy
        insert = sqlite_insert if db.get_bind().dialect.name == "sqlite" else pg_insert
        await db.execute(
            insert(Library)
            .values(
                tenant_id=tenant_id,
                revision=0,
                definitions_json=json.dumps(legacy, ensure_ascii=False),
                updated_at=datetime.now(UTC),
            )
            .on_conflict_do_nothing(index_elements=["tenant_id"])
        )
        row = await db.scalar(stmt)
    return row, json.loads(row.definitions_json)


async def _references(db, tenant_id):
    names = defaultdict(list)
    rows = await db.execute(
        _profiles(tenant_id)
        .with_only_columns(
            Profile.name, Profile.opening_message, Profile.product_info, Profile.prompt_text
        )
        .order_by(Profile.name)
    )
    for row in rows:
        for key in profile_keys(row):
            names[key].append(row.name)
    return names


def _result(row, definitions, names):
    items = [
        {"key": key, "label": label, "builtin": key in BUILTINS, "scenes": names[key]}
        for key, label in {**BUILTINS, **{k: v["label"] for k, v in definitions.items()}}.items()
    ]
    return {"revision": row.revision if row else 0, "items": items}


async def get_library(db, tenant_id):
    row, definitions = await _load(db, tenant_id, lock=False)
    return _result(row, definitions, await _references(db, tenant_id))


async def change_library(
    db, tenant_id, user_id, *, revision, old_key=None, variable=None, authorize
):
    row, definitions = await _load(db, tenant_id, lock=True)
    if revision != row.revision:
        raise CustomException(msg="公共变量已更新，请重新打开变量列表后再试", status_code=409)
    names = await _references(db, tenant_id)
    owner = user_id
    if old_key is not None:
        if old_key in BUILTINS:
            raise CustomException(msg="系统变量不能修改或删除", status_code=400)
        if old_key not in definitions:
            raise CustomException(msg="公共变量不存在", status_code=404)
        owner = definitions[old_key]["owner"]
        authorize(owner)
        if names[old_key] and (variable is None or variable.key != old_key):
            raise CustomException(
                msg=f"变量已被以下场景引用，无法删除或修改标识：{'、'.join(names[old_key])}",
                status_code=409,
                data={"scenes": names[old_key]},
            )
        del definitions[old_key]
    if variable is not None:
        key, label = variable.key, variable.label
        if key in BUILTINS or key in RESERVED or key in definitions:
            raise CustomException(msg="变量标识已存在或为系统保留标识", status_code=409)
        if label in BUILTINS.values() or any(v["label"] == label for v in definitions.values()):
            raise CustomException(msg="变量名称已存在", status_code=409)
        check_params({key: ""})
        definitions[key] = {"label": label, "owner": owner}
    row.definitions_json = json.dumps(definitions, ensure_ascii=False)
    row.revision += 1
    row.updated_by = user_id
    row.updated_at = datetime.now(UTC)
    await db.flush()
    return _result(row, definitions, names)


async def bind_variables(db, tenant_id, values, *, restore=False, previous=None):
    """与公共库写入互斥，避免校验通过后变量又被删除。恢复版本时保留历史表头。"""
    keys = referenced_keys(values["opening_message"], values["product_info"], values["prompt_text"])
    if (
        not keys
        and values.get("variables_json") == "[]"
        and (not previous or previous.variables_json == "[]")
    ):
        return
    _, definitions = await _load(db, tenant_id, lock=True)
    labels = {**BUILTINS, **{key: item["label"] for key, item in definitions.items()}}
    missing = keys.difference(labels)
    if missing:
        raise CustomException(
            msg=f"公共变量不存在，请重新选择：{'、'.join(sorted(missing))}", status_code=409
        )
    if len(keys) > 100:
        raise CustomException(msg="每个场景最多引用 100 个变量", status_code=400)
    if not restore:
        values["variables_json"] = json.dumps(
            [{"key": key, "label": labels[key]} for key in sorted(keys)],
            ensure_ascii=False,
            separators=(",", ":"),
        )

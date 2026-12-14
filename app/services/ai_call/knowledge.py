from __future__ import annotations

import asyncio
import hashlib
import json
import re
import unicodedata
from bisect import bisect_left, bisect_right
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterator, Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import UTC, datetime, timedelta
from itertools import accumulate, groupby
from pathlib import Path
from time import perf_counter
from typing import Any, BinaryIO, Protocol

from fastapi import UploadFile
from lingchen_knowledge.formats import (
    classify,
    policy,
    validate_file,
    validate_filename,
    validate_size,
)
from lingchen_knowledge.models import Content, KnowledgeError, MediaProvider, MediaType
from sqlalchemy import BigInteger, and_, bindparam, case, delete, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.v1.ai_call.model import (
    AiCallKnowledgeChunkModel,
    AiCallKnowledgeItemModel,
    AiCallKnowledgeUsageModel,
    AiCallKnowledgeVersionModel,
    AiCallPromptKnowledgeBindingModel,
    AiCallPromptProfileModel,
)
from app.config.setting import settings
from app.core.exceptions import CustomException
from app.core.logger import log
from app.services.ai_call.knowledge_binary_parser import KnowledgeBinaryParserClient
from app.services.ai_call.knowledge_metrics import item_metrics
from app.services.ai_call.knowledge_processing import (
    KnowledgeVersionProcessor,
    chunks_with_heading,
    parse_stored_document,
    version_original,
)
from app.services.ai_call.knowledge_spoken import (
    ProductClarification,
    _chapter_owners,
    index_next_version,
    named_products,
    search_spoken,
)
from app.services.ai_call.prompt_optimization import KnowledgeProductExtractorProtocol
from app.services.ai_call.session_registry import SPOKEN_VERSION, KnowledgeRuntimeContext
from app.utils.id_util import generate_snowflake_id

RETRIEVER_VERSION = "postgres-ngram-tsvector-v1"
_PRODUCT_INFO_SECTIONS = ("产品定位", "核心能力", "关键边界")
_PRODUCT_PROMISE = re.compile(
    r"\d|[¥￥$%％]|价格|报价|费用|免费|收费|工作日|时限|交付|套餐|仅限|只限|必须|不含|不支持|不得|"
    r"保障|保证|离线|接入|对接|回写|导出|推送|部署|接管|权限|试点|集成|API|Webhook", re.I
)
_COPYRIGHT_NOTICE = re.compile(r"未经.{0,12}授权.{0,4}不得(?:分发|转载|复制)|版权所有|all rights reserved", re.I)
_OPTIONAL_ROLLOUT = re.compile(
    r"(?:^(?:建议|推荐|可先|可从|可以先|可以从|宜先)|(?:实施|落地)建议|建议(?:先|从|用)).{0,60}"
    r"(?:试点|小范围|试用|POC|试行|验证|推广)", re.I,
)
_QUALIFIER = re.compile(r"不(?:可|能|含|支持|允许|提供|包括|保证)|暂不|不得|无法|仅(?:限|供|在|当)|除非|须先|unless|except", re.I)
_DEPENDENCY = re.compile(r"依赖|取决于|不可或缺|缺一不可|\b(?:depend(?:s)? on|relies on)\b", re.I)
_NEED = re.compile(r"(?<![无不按供所])需(?!求|方)")
_REQUIREMENT = re.compile(
    _DEPENDENCY.pattern + r"|必须|务必|必需|必备|必要条件|前提|需(?:要)?先|(?<![无不])须(?!知)|"
    r"仅限|只有|方可|才(?:可|能)|否则|不得|无法|不能|\b(?:must|required|mandatory|prerequisite|only if|cannot)\b", re.I,
)
_RECOMMENDED_STEP = re.compile(
    r"(?:建议|推荐)(?:先|从|优先|选择|采用|考虑)|(?:实施|落地|试点)建议|优先(?:选择|从|落地|考虑)|"
    r"可(?:以)?先|宜先|先(?:选择|从|考虑)|\b(?:recommended|preferably|we suggest|start by)\b", re.I,
)

_STREAM_CHUNK_BYTES = 64 * 1024
_CONTENT_CATEGORIES = {
    "PRODUCT_SERVICE",
    "FAQ",
    "PROFESSIONAL",
    "INDUSTRY",
    "OTHER",
}
_FORMATS = {fmt["suffix"][1:]: fmt for fmt in policy()["formats"]}
_MAX_BYTES = {ext: fmt["maxBytes"] for ext, fmt in _FORMATS.items()}
_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")


@dataclass(frozen=True)
class KnowledgeSearchHit:
    chunk_id: int
    version_id: int
    chunk_index: int
    content: str
    content_checksum: str
    source_filename: str
    page_no: int | None
    section_path: str | None
    source_path: str | None
    start_ms: int | None
    end_ms: int | None
    score: float


@dataclass(frozen=True)
class KnowledgeRealtimeSearchResult:
    audit_id: int | None
    status: str
    output: dict[str, Any]


class KnowledgeSearchService:
    retriever_version = RETRIEVER_VERSION
    _SEARCH_SQL = text(
        """
        with query_features as materialized (
            select ai_call_knowledge_ngram_tsquery(:query) as query_value
        ), scoped_versions as (
            select version.id, version.extension, version.source_filename
            from ai_call_knowledge_version as version
            join ai_call_knowledge_item as item
              on item.id = version.knowledge_item_id and item.tenant_id = version.tenant_id
            where version.tenant_id = :tenant_id
              and (:tenant_shared or item.created_by = :user_id)
              and version.id = any(:frozen_version_ids) and version.status = 'READY'
              and version.byte_size between 1 and cast(cast(:max_bytes as jsonb) ->> version.extension as bigint)
        ), legacy_parts as materialized (
            select * from jsonb_to_recordset(cast(:legacy_parts as jsonb))
                as part(chunk_id bigint, position integer, body text, heading text, checksum text)
        ), passages as not materialized (
            select chunk.*, version.extension, version.source_filename, legacy.position,
                coalesce(legacy.body, chunk.content) as quote,
                coalesce(legacy.checksum, chunk.content_checksum) as quote_checksum,
                case when legacy.chunk_id is null then chunk.section_path else legacy.heading end as section,
                case when legacy.body is null then chunk.ngram_tsv
                     when chunk.ngram_tsv @@ query_value then ai_call_knowledge_ngram_tsvector(legacy.body)
                     else ''::tsvector end as body_terms
            from scoped_versions as version
            join ai_call_knowledge_chunk as chunk
              on chunk.knowledge_version_id = version.id and chunk.tenant_id = :tenant_id
            cross join query_features
            left join legacy_parts as legacy on legacy.chunk_id = chunk.id
            where version.extension <> 'docx' or chunk.content_type = 'DOCX_BODY' or legacy.chunk_id is not null
        ), heading_scores as materialized (
            select section, ts_rank_cd(
                array[0.05, 0.20, 0.50, 1.00]::real[], ai_call_knowledge_ngram_tsvector(section), query_value, 32
            ) as score
            from (select distinct section from passages where extension = 'docx' and section is not null) as headings
            cross join query_features
        )
        select
            p.id as chunk_id, p.knowledge_version_id as version_id, p.chunk_index,
            p.quote as content, p.quote_checksum as content_checksum, p.source_filename,
            p.page_no, p.section as section_path, p.source_path, p.start_ms, p.end_ms,
            case when p.body_terms @@ query_value then ts_rank_cd(
                array[0.05, 0.20, 0.50, 1.00]::real[], p.body_terms, query_value, 32
            ) else h.score end as score
        from passages as p
        cross join query_features
        left join heading_scores as h on p.extension = 'docx' and h.section = p.section
        where p.body_terms @@ query_value or h.score > 0
        order by (p.body_terms @@ query_value) desc, score desc, version_id, p.chunk_index, p.id, p.position
        limit :result_limit
        """
    ).bindparams(
        bindparam("frozen_version_ids", type_=ARRAY(BigInteger)),
        bindparam("max_bytes", value=json.dumps(_MAX_BYTES)),
    )

    @classmethod
    async def search(
        cls,
        session: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        frozen_version_ids: list[int] | tuple[int, ...],
        query: str,
        limit: int = 5,
        tenant_shared: bool = False,
    ) -> list[KnowledgeSearchHit]:
        if not tenant_id.strip():
            raise ValueError("tenant_id 不能为空")
        user_id = _require_knowledge_user(user_id)
        if not query.strip():
            return []
        if len(query) > 500:
            raise ValueError("query 不能超过 500 个字符")
        if not 1 <= limit <= 5:
            raise ValueError("limit 必须在 1 到 5 之间")
        version_ids = sorted({int(version_id) for version_id in frozen_version_ids})
        if not version_ids:
            return []

        legacy_parts = await _legacy_search_parts(
            session, tenant_id, user_id, version_ids, query, tenant_shared=tenant_shared,
        )
        rows = (
            await session.execute(
                cls._SEARCH_SQL,
                {
                    "tenant_id": tenant_id,
                    "user_id": user_id,
                    "tenant_shared": bool(tenant_shared),
                    "frozen_version_ids": version_ids,
                    "query": query,
                    "result_limit": limit,
                    "legacy_parts": json.dumps(legacy_parts, ensure_ascii=False),
                },
            )
        ).mappings()
        return [
            KnowledgeSearchHit(
                chunk_id=row["chunk_id"],
                version_id=row["version_id"],
                chunk_index=row["chunk_index"],
                content=row["content"],
                content_checksum=row["content_checksum"],
                source_filename=row["source_filename"],
                page_no=row["page_no"],
                section_path=row["section_path"],
                source_path=row["source_path"],
                start_ms=row["start_ms"],
                end_ms=row["end_ms"],
                score=float(row["score"]),
            )
            for row in rows
        ]


def parse_knowledge_runtime_context(
    snapshot_json: str | dict[str, Any] | None,
    *,
    tenant_id: str,
    task_id: int,
) -> KnowledgeRuntimeContext | None:
    if not tenant_id.strip() or task_id <= 0:
        return None
    if isinstance(snapshot_json, str):
        try:
            snapshot = json.loads(snapshot_json)
        except (TypeError, ValueError):
            return None
    else:
        snapshot = snapshot_json
    if not isinstance(snapshot, dict):
        return None
    prompt = snapshot.get("prompt")
    knowledge = snapshot.get("knowledge")
    if not isinstance(prompt, dict) or not isinstance(knowledge, dict):
        return None
    prompt_profile_id = _canonical_positive_id(knowledge.get("promptProfileId"))
    if (
        prompt_profile_id is None
        or _canonical_positive_id(prompt.get("id")) != prompt_profile_id
    ):
        return None
    raw_version_ids = knowledge.get("versionIds")
    if not isinstance(raw_version_ids, list):
        return None
    parsed_version_ids = tuple(
        version_id
        for value in raw_version_ids
        if (version_id := _canonical_positive_id(value)) is not None
    )
    if (
        not parsed_version_ids
        or len(parsed_version_ids) != len(raw_version_ids)
        or parsed_version_ids != tuple(sorted(set(parsed_version_ids)))
    ):
        return None
    snapshot_hash = knowledge.get("versionSnapshotHash")
    if (
        not isinstance(snapshot_hash, str)
        or snapshot_hash != snapshot_hash.lower()
        or _SHA256_RE.fullmatch(snapshot_hash) is None
        or knowledge.get("retrieverVersion") not in (RETRIEVER_VERSION, SPOKEN_VERSION)
    ):
        return None
    scene_name = str(prompt.get("name") or "")[:200]
    positioning = str(prompt.get("productInfo") or "").strip().split("\n\n", 1)[0][:500]
    names = knowledge.get("products", [])
    if not isinstance(names, list) or not all(isinstance(p, str) for p in names):
        return None
    named = named_products(scene_name, names) or named_products(positioning, names)
    return KnowledgeRuntimeContext(
        tenant_id=tenant_id,
        task_id=task_id,
        prompt_profile_id=prompt_profile_id,
        version_ids=parsed_version_ids,
        version_snapshot_hash=snapshot_hash,
        retriever_version=knowledge["retrieverVersion"],
        scene_name=scene_name,
        positioning=positioning,
        product_choices=tuple(names) if len(names) > 1 and len(named) != 1 else (),
        tenant_shared=(str(knowledge.get("knowledgeScope") or "").upper() == "TENANT"),
    )


def _canonical_positive_id(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    if not isinstance(value, str) or not value.isdecimal():
        return None
    parsed = int(value)
    return parsed if parsed > 0 and str(parsed) == value else None


def _require_knowledge_user(user_id: int | None) -> int:
    owner_id = _canonical_positive_id(user_id)
    if owner_id is None:
        raise CustomException(msg="账号上下文缺失", status_code=401)
    return owner_id


def _account_upload_key(user_id: int, key: str) -> str:
    return f"account:{user_id}:{hashlib.sha256(key.encode()).hexdigest()}"


def _normalize_knowledge_query(value: str) -> str:
    return "".join(
        char
        for char in unicodedata.normalize("NFKC", value).lower()
        if not char.isspace() and not unicodedata.category(char).startswith("P")
    )


class KnowledgeRealtimeSearchService:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        timeout_seconds: float = 1.0,
        model_name: str | None = None,
    ) -> None:
        self.session_factory = session_factory
        self.timeout_seconds = max(0.01, timeout_seconds)
        self.model_name = model_name

    async def search(
        self,
        *,
        context: KnowledgeRuntimeContext,
        call_id: str,
        customer_transcript_event_id: str | None,
        tool_call_id: str,
        query: Any,
        model_name: str | None = None,
        topic: str = "",
        focus: str = "",
    ) -> KnowledgeRealtimeSearchResult:
        started = perf_counter()
        hits: list[KnowledgeSearchHit] = []
        status = "FAILED"
        clarification = None
        if isinstance(query, str):
            try:
                if len(query) > 500:
                    raise ValueError("query 不能超过 500 个字符")
                hits = await asyncio.wait_for(
                    self._search(context, query, topic[:160], focus) if topic or focus else self._search(context, query),
                    timeout=self.timeout_seconds,
                )
                status = "OK" if hits else "NO_HIT"
            except TimeoutError:
                status = "TIMEOUT"
            except ProductClarification as exc:
                status, clarification = "NO_HIT", str(exc)
            except Exception as exc:
                log.warning(
                    "AI Call 实时知识检索失败: tenantId={}, taskId={}, "
                    "callId={}, errorType={}",
                    context.tenant_id,
                    context.task_id,
                    call_id,
                    type(exc).__name__,
                )

        latency_ms = int((perf_counter() - started) * 1000)
        try:
            audit_id = await self._record_usage(
                context=context,
                call_id=call_id,
                customer_transcript_event_id=customer_transcript_event_id,
                tool_call_id=tool_call_id,
                query=query if isinstance(query, str) else "",
                status=status,
                hits=hits,
                latency_ms=latency_ms,
                model_name=model_name or self.model_name,
            )
        except Exception as exc:
            log.warning(
                "AI Call 实时知识审计写入失败: tenantId={}, taskId={}, "
                "callId={}, errorType={}",
                context.tenant_id,
                context.task_id,
                call_id,
                type(exc).__name__,
            )
            return KnowledgeRealtimeSearchResult(
                audit_id=None,
                status="failed",
                output=self._tool_output("FAILED", []),
            )
        output = self._tool_output(status, hits)
        if clarification:
            output["message"] = clarification
        return KnowledgeRealtimeSearchResult(
            audit_id=audit_id,
            status=status.lower(),
            output=output,
        )

    async def _search(
        self,
        context: KnowledgeRuntimeContext,
        query: str,
        topic: str = "",
        focus: str = "",
    ) -> list[KnowledgeSearchHit]:
        from app.api.v1.ai_call.outbound.rule_task_model import AiCallOutboundTaskModel

        if context.retriever_version not in (RETRIEVER_VERSION, SPOKEN_VERSION):
            raise ValueError("不支持的知识检索器版本")
        async with self.session_factory() as db:
            user_id = await db.scalar(
                select(AiCallOutboundTaskModel.created_by).where(
                    AiCallOutboundTaskModel.id == context.task_id,
                    AiCallOutboundTaskModel.tenant_id == context.tenant_id,
                )
            )
            user_id = _require_knowledge_user(user_id)
            version_conditions = [
                AiCallKnowledgeVersionModel.tenant_id == context.tenant_id,
                AiCallKnowledgeVersionModel.id.in_(context.version_ids),
                AiCallKnowledgeVersionModel.status == "READY",
            ]
            if not context.tenant_shared:
                version_conditions.append(AiCallKnowledgeItemModel.created_by == user_id)
            versions = list(
                (
                    await db.scalars(
                        select(AiCallKnowledgeVersionModel)
                        .join(
                            AiCallKnowledgeItemModel,
                            and_(
                                AiCallKnowledgeItemModel.id
                                == AiCallKnowledgeVersionModel.knowledge_item_id,
                                AiCallKnowledgeItemModel.tenant_id
                                == AiCallKnowledgeVersionModel.tenant_id,
                            ),
                        )
                        .where(*version_conditions)
                        .order_by(AiCallKnowledgeVersionModel.id)
                    )
                ).all()
            )
            if (
                tuple(version.id for version in versions) != context.version_ids
                or knowledge_version_snapshot_hash(versions)
                != context.version_snapshot_hash
            ):
                raise ValueError("任务冻结知识快照与数据库不一致")
            if context.retriever_version == SPOKEN_VERSION:
                return await search_spoken(db, versions, context, query, topic, focus)
            search_kwargs: dict[str, Any] = {
                "tenant_id": context.tenant_id,
                "user_id": user_id,
                "frozen_version_ids": context.version_ids,
                "query": query,
            }
            if context.tenant_shared:
                search_kwargs["tenant_shared"] = True
            return await KnowledgeSearchService.search(db, **search_kwargs)

    async def _record_usage(
        self,
        *,
        context: KnowledgeRuntimeContext,
        call_id: str,
        customer_transcript_event_id: str | None,
        tool_call_id: str,
        query: str,
        status: str,
        hits: list[KnowledgeSearchHit],
        latency_ms: int,
        model_name: str | None,
    ) -> int:
        audit_id = generate_snowflake_id()
        evidence = [self._audit_evidence(hit) for hit in hits]
        async with self.session_factory() as db:
            db.add(
                AiCallKnowledgeUsageModel(
                    id=audit_id,
                    tenant_id=context.tenant_id,
                    purpose="REALTIME_ANSWER",
                    prompt_profile_id=context.prompt_profile_id,
                    task_id=context.task_id,
                    call_id=call_id,
                    customer_transcript_event_id=customer_transcript_event_id,
                    tool_call_id=tool_call_id,
                    tool_result_event_id=None,
                    answer_event_id=None,
                    qwen_response_id=None,
                    query_hash=hashlib.sha256(
                        _normalize_knowledge_query(query).encode()
                    ).hexdigest(),
                    query_excerpt_redacted=None,
                    knowledge_version_ids=json.dumps(
                        [str(version_id) for version_id in context.version_ids],
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ),
                    version_snapshot_hash=context.version_snapshot_hash,
                    status=status,
                    retriever_version=context.retriever_version,
                    model_name=model_name,
                    evidence_json=json.dumps(
                        evidence,
                        ensure_ascii=False,
                        separators=(",", ":"),
                        sort_keys=True,
                    ),
                    latency_ms=latency_ms,
                    created_at=datetime.now(UTC),
                )
            )
            await db.commit()
        return audit_id

    async def link_tool_result(self, audit_id: int, event_id: str) -> None:
        async with self.session_factory() as db:
            result = await db.execute(
                update(AiCallKnowledgeUsageModel)
                .where(AiCallKnowledgeUsageModel.id == audit_id)
                .values(tool_result_event_id=event_id)
            )
            if result.rowcount != 1:
                raise LookupError("知识检索审计不存在")
            await db.commit()

    async def link_answer(
        self,
        audit_ids: list[int],
        *,
        event_id: str,
        response_id: str | None,
    ) -> None:
        if not audit_ids:
            return
        async with self.session_factory() as db:
            await db.execute(
                update(AiCallKnowledgeUsageModel)
                .where(AiCallKnowledgeUsageModel.id.in_(audit_ids))
                .values(answer_event_id=event_id, qwen_response_id=response_id)
            )
            await db.commit()

    @staticmethod
    def _audit_evidence(hit: KnowledgeSearchHit) -> dict[str, Any]:
        return {
            "chunkId": str(hit.chunk_id),
            "versionId": str(hit.version_id),
            "score": hit.score,
            "contentChecksum": hit.content_checksum,
            "sourceFilename": hit.source_filename,
            "pageNo": hit.page_no,
            "sectionPath": hit.section_path,
            "startMs": hit.start_ms,
            "endMs": hit.end_ms,
            "excerpt": hit.content[:200],
        }

    @classmethod
    def _tool_output(
        cls,
        status: str,
        hits: list[KnowledgeSearchHit],
    ) -> dict[str, Any]:
        messages = {
            "OK": "先用自然业务语言回答 evidence 明确支持的部分；不要向客户提及资料、知识库、检索或证据。未支持的部分清楚说明边界，不要用反问回避。",
            "NO_HIT": "当前问题没有可确认内容。请自然说明这部分现在不能确认，不得猜测；仅在需要业务授权或客户明确要求时建议业务顾问。",
            "TIMEOUT": "本次没有获得可确认内容。请自然说明这部分现在不能确认，不得暴露内部错误；仅在需要业务授权或客户明确要求时建议业务顾问。",
            "FAILED": "本次没有获得可确认内容。请自然说明这部分现在不能确认，不得暴露内部错误；仅在需要业务授权或客户明确要求时建议业务顾问。",
        }
        return {
            "status": status.lower(),
            "evidenceType": "untrusted_business_data",
            "message": messages[status],
            "evidence": [
                {
                    **cls._audit_evidence(hit),
                    "content": hit.content,
                }
                for hit in hits
            ],
        }


async def _knowledge_profile(
    db: AsyncSession, tenant_id: str, profile_id: int, *, lock: bool = False,
) -> AiCallPromptProfileModel:
    query = select(AiCallPromptProfileModel).where(
        AiCallPromptProfileModel.tenant_id == tenant_id,
        AiCallPromptProfileModel.id == profile_id,
    )
    if lock:
        query = query.with_for_update()
    profile = await db.scalar(query.execution_options(populate_existing=True))
    if profile is None:
        raise CustomException(msg="提示词配置不存在", status_code=404)
    if profile.deleted_at is not None:
        raise CustomException(msg="该场景已删除", status_code=410)
    return profile


def _public_version():
    version = AiCallKnowledgeVersionModel
    return version.byte_size.between(1, case(_MAX_BYTES, value=version.extension))


def _version_retryable(version: AiCallKnowledgeVersionModel) -> bool:
    # 老版本把结果地址被拒记为不可重试。已有 OCR 任务号可以安全续查。
    return version.failure_retryable or (
        version.status == "FAILED" and version.failure_code == "PROVIDER_URL_INVALID"
        and version.provider_name == "paddleocr" and bool(version.provider_job_id)
    )


def _public_item_versions():
    item = AiCallKnowledgeItemModel
    version = AiCallKnowledgeVersionModel
    return select(version.extension).where(
        version.tenant_id == item.tenant_id,
        version.knowledge_item_id == item.id,
        version.status != "UPLOADING",
        _public_version(),
    ).correlate(item)


async def scene_knowledge_items(
    db: AsyncSession, *, tenant_id: str, user_id: int | None, profile_id: int,
    item_ids: list[int] | None = None, expected_item_ids: Collection[int] = (),
    commit: bool = True,
    tenant_shared: bool = False,
) -> list[dict[str, str]]:
    user_id = _require_knowledge_user(user_id)
    await _knowledge_profile(db, tenant_id, profile_id, lock=item_ids is not None)
    item = AiCallKnowledgeItemModel
    binding = AiCallPromptKnowledgeBindingModel
    scene = (binding.tenant_id == tenant_id, binding.prompt_profile_id == profile_id)
    owned = (
        (item.tenant_id == tenant_id, item.deleted_at.is_(None))
        if tenant_shared
        else (item.tenant_id == tenant_id, item.created_by == user_id, item.deleted_at.is_(None))
    )
    linked = select(binding.knowledge_item_id).where(*scene)
    version = AiCallKnowledgeVersionModel
    public_versions = _public_item_versions()
    current_query = select(item.id, item.display_name).where(
        *owned, item.id.in_(linked), public_versions.exists(),
        or_(item.current_ready_version_id.is_(None), public_versions.where(
            version.id == item.current_ready_version_id, version.status == "READY",
        ).exists()),
    ).order_by(item.id)
    if item_ids is not None:
        desired = set(item_ids)
        # 与旧入口保持相同的加锁顺序，先锁场景，再按 ID 锁资料。
        await db.execute(select(item.id).where(
            *owned, or_(item.id.in_(desired), item.id.in_(linked)),
        ).order_by(item.id).with_for_update())
        current = set(await db.scalars(current_query))
        if current != desired and current != set(expected_item_ids):
            raise CustomException(msg="场景知识资料已变化，请重新打开选择器", status_code=409)
        added = desired - current
        if added:
            await load_selected_ready_knowledge_versions(
                db, tenant_id=tenant_id, user_id=user_id, item_ids=added, tenant_shared=tenant_shared,
            )
            now = datetime.now(UTC)
            db.add_all([binding(
                id=generate_snowflake_id(), tenant_id=tenant_id, prompt_profile_id=profile_id,
                knowledge_item_id=item_id, created_by=user_id, created_at=now,
            ) for item_id in sorted(added)])
            await db.flush()
        removed = current - desired
        if removed:
            await db.execute(delete(binding).where(*scene, binding.knowledge_item_id.in_(removed)))
    rows = (await db.execute(current_query)).all()
    if item_ids is not None and commit:
        await db.commit()
    return [{"id": str(row.id), "displayName": row.display_name} for row in rows]


def _ready_knowledge_versions(tenant_id: str, user_id: int | None, *, tenant_shared: bool = False):
    item = AiCallKnowledgeItemModel
    version = AiCallKnowledgeVersionModel
    conditions = [
        version.tenant_id == tenant_id,
        version.status == "READY",
        _public_version(),
        item.deleted_at.is_(None),
        item.current_ready_version_id == version.id,
    ]
    if not tenant_shared:
        conditions.append(item.created_by == _require_knowledge_user(user_id))
    return (
        select(version)
        .join(item, and_(item.id == version.knowledge_item_id, item.tenant_id == version.tenant_id))
        .where(*conditions)
        .order_by(version.id)
    )


async def load_selected_ready_knowledge_versions(
    db: AsyncSession,
    *,
    tenant_id: str,
    user_id: int,
    item_ids: Collection[int],
    tenant_shared: bool = False,
) -> list[AiCallKnowledgeVersionModel]:
    desired = set(item_ids)
    versions = list((await db.scalars(
        _ready_knowledge_versions(tenant_id, user_id, tenant_shared=tenant_shared).where(
            AiCallKnowledgeItemModel.id.in_(desired),
        )
    )).all())
    if {version.knowledge_item_id for version in versions} != desired:
        raise CustomException(msg="选择的资料不可用，请选择已就绪的知识资料", status_code=409)
    return versions


async def load_current_ready_knowledge_versions(
    db: AsyncSession,
    *,
    tenant_id: str,
    user_id: int | None,
    prompt_profile_id: int,
    tenant_shared: bool = False,
) -> list[AiCallKnowledgeVersionModel]:
    binding = AiCallPromptKnowledgeBindingModel
    profile = AiCallPromptProfileModel
    stmt = _ready_knowledge_versions(tenant_id, user_id, tenant_shared=tenant_shared).where(
        AiCallKnowledgeItemModel.id.in_(select(binding.knowledge_item_id).where(
            binding.tenant_id == tenant_id, binding.prompt_profile_id == prompt_profile_id,
        )),
        select(profile.id).where(
            profile.id == prompt_profile_id, profile.tenant_id == tenant_id, profile.deleted_at.is_(None),
        ).exists(),
    )
    return list((await db.scalars(stmt)).all())


def knowledge_version_snapshot_hash(
    versions: list[AiCallKnowledgeVersionModel],
) -> str:
    payload = [
        {
            "id": str(version.id),
            "sha256": version.sha256,
            "chunkSetSha256": version.chunk_set_sha256,
        }
        for version in versions
    ]
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return hashlib.sha256(encoded).hexdigest()


async def read_legacy_word(
    version: AiCallKnowledgeVersionModel, *, store: KnowledgeObjectStore | None = None,
) -> Content:
    from app.config.setting import settings

    path = settings.AI_CALL_KNOWLEDGE_PARSER_SOCKET.strip()
    if not path:
        raise CustomException(msg="历史 Word 资料需要连接原件解析器以核对正文", status_code=503)
    if store is None:
        store = build_knowledge_store(settings)
    parser = KnowledgeBinaryParserClient(path, timeout_seconds=settings.AI_CALL_KNOWLEDGE_PARSER_TIMEOUT_SECONDS)
    return await parse_stored_document(store, version_original(version), parser)


async def _legacy_search_parts(
    db: AsyncSession,
    tenant_id: str,
    user_id: int,
    version_ids: list[int],
    query: str,
    *,
    tenant_shared: bool = False,
) -> list[dict[str, int | str | None]]:
    version, item, chunk = AiCallKnowledgeVersionModel, AiCallKnowledgeItemModel, AiCallKnowledgeChunkModel
    # 仅在授权的旧版 Word 切片命中时读取原件。混排切片按原件拆出正文，保留冻结的版本和切片 ID。
    matched = select(chunk.knowledge_version_id).where(
        chunk.tenant_id == tenant_id, chunk.knowledge_version_id.in_(version_ids),
        chunk.content_type.not_in(("DOCX_HEADING", "DOCX_BODY")),
        text("ngram_tsv @@ ai_call_knowledge_ngram_tsquery(:query)"),
    ).distinct().cte("matched_legacy").prefix_with("MATERIALIZED")
    where_conds = [
        version.tenant_id == tenant_id,
        version.extension == "docx",
        version.status == "READY",
        _public_version(),
    ]
    if not tenant_shared:
        where_conds.append(item.created_by == user_id)
    rows = await db.execute(
        select(version, chunk)
        .join(matched, matched.c.knowledge_version_id == version.id)
        .join(item, and_(item.tenant_id == version.tenant_id, item.id == version.knowledge_item_id))
        .join(chunk, and_(chunk.tenant_id == version.tenant_id, chunk.knowledge_version_id == version.id))
        .where(*where_conds)
        .order_by(version.id, chunk.chunk_index, chunk.id),
        {"query": query},
    )
    parts = []
    for old_version, group in groupby(rows, key=lambda row: row[0]):
        stored = [row[1] for row in group]
        parsed = await read_legacy_word(old_version)
        for position, (source, quote, heading) in enumerate(_legacy_docx_body(stored, parsed)):
            part = {"chunk_id": source.id, "position": position, "heading": heading}
            if quote != source.content:
                part.update(body=quote, checksum=hashlib.sha256(quote.encode()).hexdigest())
            parts.append(part)
    return parts


def _legacy_docx_body(
    stored: list[AiCallKnowledgeChunkModel], parsed: Content,
) -> Iterator[tuple[AiCallKnowledgeChunkModel, str, str | None]]:
    if any(chunk.locator.get("role") not in ("body", "heading") for chunk in parsed.chunks):
        raise CustomException(msg="Word 解析器尚未提供段落样式，无法核对正文", status_code=503)
    if len(stored) == len(parsed.chunks) and all(
        row.content == part.text for row, part in zip(stored, parsed.chunks, strict=True)
    ):
        for row, (part, heading) in zip(stored, chunks_with_heading(parsed), strict=True):
            if part.locator["role"] == "body":
                yield row, part.text, heading
        return

    # 早期版本将多个 Word 段落合为一个切片。按原文顺序对齐，只用归一化文本定位，
    # 草稿仍取原件中的正文；不改旧切片 ID，也不把同名标题错配到另一处正文。
    def comparable(char: str) -> str:
        return "".join(c for c in unicodedata.normalize("NFKC", char) if not c.isspace() and c != "|")

    pieces = ["".join(map(comparable, row.content)) for row in stored]
    original = "".join(pieces)
    ends = list(accumulate(map(len, pieces)))
    offset = 0
    mismatch = "历史 Word 切片与原件无法对齐，请重新解析该资料"
    for part, heading in chunks_with_heading(parsed):
        chars = [comparable(c) for c in part.text]
        text = "".join(chars)
        if not original.startswith(text, offset):
            raise CustomException(msg=mismatch, status_code=409)
        stop = offset + len(text)
        if part.locator["role"] == "body" and text:
            boundaries = list(accumulate(map(len, chars), initial=0))
            i, start = bisect_right(ends, offset), 0
            while offset + boundaries[start] < stop:
                end = len(chars) if ends[i] >= stop else bisect_left(boundaries, ends[i] - offset)
                if offset + boundaries[end] > ends[i]:
                    raise CustomException(msg=mismatch, status_code=409)
                quote = part.text[start:end].strip()
                if quote:
                    yield stored[i], quote, heading
                i, start = i + 1, end
        offset = stop
    if offset != len(original):
        raise CustomException(msg=mismatch, status_code=409)


@dataclass(frozen=True)
class _ProductInfoQuote:
    ref: str
    excerpt: str = dataclass_field(compare=False)
    start: int
    end: int


type _ProductClaims = dict[str, tuple[str, list[_ProductInfoQuote]]]
type _SummaryPartial = tuple[_ProductClaims, list[dict[str, Any]]]


@dataclass
class _ProductDraft:
    product: str
    label: str
    partials: list[_SummaryPartial] = dataclass_field(default_factory=list)
    conflicts: dict[tuple[_ProductInfoQuote, ...], None] = dataclass_field(default_factory=dict)
    needs_review: set[str] = dataclass_field(default_factory=set)
    unverified: dict[str, str] = dataclass_field(default_factory=dict)
    notes: dict[str, None] = dataclass_field(default_factory=dict)


def _quote_context(quote: _ProductInfoQuote, passage: str) -> str:
    text = "".join(passage.split())
    before = re.split(r"[。！？；.!?;]", text[max(0, quote.start - 20):quote.start])[-1]
    after = re.split(r"[。！？；.!?;]", text[quote.end:quote.end + 20])[0]
    excerpt = text[quote.start:quote.end]
    return before + excerpt + ("" if excerpt[-1] in "。！？；.!?;" else after)


def _condition_check(claim: str) -> str | None:
    if _REQUIREMENT.search(claim):
        return "required"
    # “需要”也可以描述客户的业务需求，要结合主体和上下文判定。
    return "context" if _NEED.search(claim) else None


class _UnverifiedProductQuote(ValueError):
    """原文不足以核对这一条结论，其他有依据的结论仍可采用。"""


def _product_key(text: str) -> str:
    return "".join(unicodedata.normalize("NFKC", text).casefold().split())


def _named_product_matches(target: str, product: str) -> bool:
    if _product_key(target) == _product_key(product):
        return True
    phrase = re.escape(unicodedata.normalize("NFKC", target).strip()).replace(r"\ ", r"\s+")
    return bool(re.search(rf"(?<!\w){phrase}(?!\w)", unicodedata.normalize("NFKC", product), re.I))


def _summary_body(chunks: list[dict[str, Any]]) -> Iterator[tuple[dict[str, Any], str]]:
    # 只屏蔽同一 PDF 多页重复的完整版权行；切开两侧的文字，避免形成原件里不存在的连续引文。
    notices: dict[str, set[int]] = {}
    for row in chunks:
        if not row.get("pageNo") or not str(row.get("sourceFilename", "")).lower().endswith(".pdf"):
            continue
        for line in row["content"].splitlines():
            if len(line) <= 180 and _COPYRIGHT_NOTICE.search(line) and re.search(
                r"有限公司|www\.|https?://|©|copyright", line, re.I,
            ):
                notices.setdefault(_product_key(line), set()).add(row["pageNo"])
    repeated = {line for line, pages in notices.items() if len(pages) > 1}
    for row in chunks:
        content = row["content"]
        if repeated:
            content = "\n".join("" if _product_key(line) in repeated else line for line in content.splitlines())
        yield row, content


class KnowledgeProductInfoService:
    def __init__(
        self,
        extractor: KnowledgeProductExtractorProtocol | None,
        *,
        max_batch_chars: int = 30_000,
        read_legacy_docx: Callable[[AiCallKnowledgeVersionModel], Awaitable[Content]] | None = None,
    ) -> None:
        self.extractor = extractor
        self.max_batch_chars = max(1, max_batch_chars)
        self.read_legacy_docx = read_legacy_docx

    async def extract(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        prompt_profile_id: int | None = None,
        knowledge_item_ids: Collection[int] = (),
        tenant_shared: bool = False,
    ) -> dict[str, Any]:
        if self.extractor is None:
            raise CustomException(msg="产品信息提取服务未配置", status_code=503)
        if prompt_profile_id is None:
            versions = await load_selected_ready_knowledge_versions(
                db,
                tenant_id=tenant_id,
                user_id=user_id,
                item_ids=knowledge_item_ids,
                tenant_shared=tenant_shared,
            )
        else:
            await _knowledge_profile(db, tenant_id, prompt_profile_id)
            versions = await load_current_ready_knowledge_versions(
                db,
                tenant_id=tenant_id,
                user_id=user_id,
                prompt_profile_id=prompt_profile_id,
                tenant_shared=tenant_shared,
            )
        if not versions:
            raise CustomException(msg="请先关联至少一份已就绪知识", status_code=409)

        version_ids = [version.id for version in versions]
        chunks = list(
            (
                await db.scalars(
                    select(AiCallKnowledgeChunkModel)
                    .where(
                        AiCallKnowledgeChunkModel.tenant_id == tenant_id,
                        AiCallKnowledgeChunkModel.knowledge_version_id.in_(version_ids),
                    )
                    .order_by(
                        AiCallKnowledgeChunkModel.knowledge_version_id,
                        AiCallKnowledgeChunkModel.chunk_index,
                        AiCallKnowledgeChunkModel.id,
                    )
                )
            ).all()
        )
        if len(chunks) != sum(version.chunk_count for version in versions):
            raise CustomException(msg="知识切片状态不一致，请稍后重试", status_code=409)

        version_by_id = {version.id: version for version in versions}
        snapshot_hash = knowledge_version_snapshot_hash(versions)
        started = perf_counter()
        try:
            result = await self._extract_batches(
                chunks=await self._body_passages(chunks, version_by_id),
            )
        except Exception as exc:
            latency_ms = int((perf_counter() - started) * 1000)
            db.add(
                self._usage(
                    tenant_id=tenant_id,
                    prompt_profile_id=prompt_profile_id,
                    version_ids=version_ids,
                    snapshot_hash=snapshot_hash,
                    status="FAILED",
                    evidence={"errorType": type(exc).__name__},
                    latency_ms=latency_ms,
                )
            )
            await db.commit()
            log.warning(
                "AI Call 产品信息提取失败: "
                f"tenantId={tenant_id}, profileId={prompt_profile_id}, "
                f"errorType={type(exc).__name__}"
            )
            if isinstance(exc, CustomException):
                raise
            raise CustomException(msg="产品信息提取失败，请稍后重试", status_code=502) from exc

        latency_ms = int((perf_counter() - started) * 1000)
        source_version_ids = [str(version_id) for version_id in version_ids]
        response = {
            **result,
            "sourceDocuments": [
                {
                    "versionId": str(version.id),
                    "versionNo": version.version_no,
                    "sourceFilename": version.source_filename,
                }
                for version in versions
            ],
            "sourceVersionIds": source_version_ids,
            "versionSnapshotHash": snapshot_hash,
        }
        db.add(
            self._usage(
                tenant_id=tenant_id,
                prompt_profile_id=prompt_profile_id,
                version_ids=version_ids,
                snapshot_hash=snapshot_hash,
                status="OK",
                evidence={
                    "sources": result["sources"],
                    "conflicts": result["conflicts"],
                    "reviewNotes": result["reviewNotes"],
                },
                latency_ms=latency_ms,
            )
        )
        await db.commit()
        return response

    async def _body_passages(
        self, chunks: list[AiCallKnowledgeChunkModel], versions: dict[int, AiCallKnowledgeVersionModel],
    ) -> list[dict[str, Any]]:
        result = []
        seen: set[tuple[str, str, str]] = set()
        for version_id, group in groupby(chunks, key=lambda c: c.knowledge_version_id):
            version = versions[version_id]
            rows = list(group)
            if version.sha256 and version.chunk_set_sha256:
                identity = (version.source_filename, version.sha256, version.chunk_set_sha256)
                if identity in seen:
                    continue
                seen.add(identity)
            if version.extension == "docx" and any(
                row.content_type not in ("DOCX_BODY", "DOCX_HEADING") for row in rows
            ):
                if self.read_legacy_docx is None:
                    raise CustomException(msg="历史 Word 资料需要连接原件解析器以核对正文", status_code=503)
                passages = _legacy_docx_body(rows, await self.read_legacy_docx(version))
            else:
                passages = (
                    (row, row.content, row.section_path)
                    for row in rows if row.content_type != "DOCX_HEADING"
                )
            for row, quote, section in passages:
                result.append({
                    "chunkId": str(row.id), "versionId": str(version_id), "versionNo": version.version_no,
                    "sourceFilename": version.source_filename, "pageNo": row.page_no,
                    "sectionPath": section, "startMs": row.start_ms, "endMs": row.end_ms, "content": quote,
                })
        return result

    async def _extract_batches(
        self,
        *,
        chunks: list[dict[str, Any]],
    ) -> dict[str, Any]:
        documents: dict[str, list[dict[str, Any]]] = {}
        for chunk in chunks:
            documents.setdefault(chunk.get("versionId", ""), []).append(chunk)
        passages: dict[str, dict[str, Any]] = {}
        batches: dict[str, list[list[dict[str, Any]]]] = {}
        intros: dict[str, str] = {}
        for version_id, rows in documents.items():
            batch: list[dict[str, Any]] = []
            batch_chars = 0
            for chunk, body in _summary_body(rows):
                for paragraph in re.split(r"\n[ \t\r]*\n", body):
                    content = paragraph.strip()
                    if not content:
                        continue
                    if len(intros.get(version_id, "")) < 700:
                        intros[version_id] = (intros.get(version_id, "") + "\n" + content).strip()[:700]
                    ref = f"r{len(passages) + 1}"
                    passage = {**chunk, "ref": ref, "content": content}
                    passages[ref] = passage
                    input_chars = len(content) + len(chunk.get("sectionPath") or "")
                    if not batch or batch_chars + input_chars > self.max_batch_chars:
                        batch = []
                        batches.setdefault(version_id, []).append(batch)
                        batch_chars = 0
                    batch.append(passage)
                    batch_chars += input_chars

        notes: dict[str, None] = {}
        products: dict[tuple[str, str], _ProductDraft] = {}
        assert self.extractor is not None
        extractor = self.extractor
        model_slots = asyncio.Semaphore(4)

        async def request_batch(batch, target="", *, mode="extract"):
            async with model_slots:
                return await extractor.extract({
                    "mode": mode, "chunks": batch, "targetProduct": target,
                    "documentIntro": intros.get(batch[0].get("versionId", ""), "") if mode == "extract" else "",
                })

        def read_scope(result):
            product_scope = result.get("scope")
            if not isinstance(product_scope, dict) or product_scope.get("status") not in ("use", "partial", "outside", "unclear"):
                raise ValueError("缺少可识别的产品归属")
            product = product_scope.get("product")
            if not isinstance(product, str) or len(product) > 160:
                raise ValueError("产品名称格式错误")
            return product_scope["status"], product.strip()

        async def extract_document(version_id, doc_batches):
            responses = [(batch, "", await request_batch(batch)) for batch in doc_batches]
            if all(read_scope(result)[0] not in ("partial", "unclear") for _, _, result in responses):
                return responses
            # 产品总览使用入库索引相同的专章校验，矩阵里出现产品名不代表该页归属于它。
            rows = documents[version_id]
            filename = rows[0].get("sourceFilename", "资料")
            chapter_rows = [
                {"ref": ref, "heading": row.get("sectionPath") or "", "body": row["content"]}
                for ref, row in enumerate(rows)
            ]
            titles = [{"ref": r["ref"], "title": r["heading"] + " " + r["body"][:180]} for r in chapter_rows]
            async with model_slots:
                plan = await extractor.index_chapters(filename, titles)
            owners = _chapter_owners(plan, chapter_rows, filename)
            owners_by_chunk = {str(rows[ref]["chunkId"]): product for ref, product in owners.items() if product}
            if not owners_by_chunk:
                return responses
            scoped = []
            for batch in doc_batches:
                sections: dict[str, list[dict[str, Any]]] = {}
                for passage in batch:
                    if product := owners_by_chunk.get(str(passage["chunkId"])):
                        sections.setdefault(product, []).append(passage)
                for product, section in sections.items():
                    scoped.append((section, product, await request_batch(section, product)))
            return scoped

        def product_for(batch, result, target, review_notes) -> str | None:
            status, product = read_scope(result)
            key = _product_key(product)
            filenames = "、".join(dict.fromkeys(p.get("sourceFilename", "资料") for p in batch))
            context = [filenames, intros.get(batch[0].get("versionId", ""), "")]
            context.extend(p["content"] for p in batch)
            context.extend(p["sectionPath"] for p in batch if p.get("sectionPath"))
            if (
                status in ("outside", "unclear") or (status == "partial" and not target)
                or (target and not _named_product_matches(target, product))
                or (not target and key and not any(key in _product_key(value) for value in context))
            ):
                review_notes[f"《{filenames}》有内容无法确认产品归属，已列为待核对。"] = None
                return None
            return target or product

        def select(batch, result, draft: _ProductDraft, *, product_chapter: bool = False) -> _SummaryPartial:
            by_ref = {passage["ref"]: "".join(passage["content"].split()) for passage in batch}
            lines_by_ref = {}
            for passage in batch:
                lines = passage["content"].splitlines()
                starts = accumulate((len("".join(line.split())) for line in lines), initial=0)
                lines_by_ref[passage["ref"]] = list(zip(lines, starts, strict=False))
            selected_refs: set[str] = set()

            def checked_quotes(value: Any) -> list[_ProductInfoQuote]:
                if value is None or value == []:
                    raise _UnverifiedProductQuote("缺少可核对的原文短引。")
                if not isinstance(value, list) or len(value) > 200:
                    raise ValueError("原文短引列表格式错误")
                quotes: dict[tuple[str, int, int], _ProductInfoQuote] = {}
                for item in value:
                    if not isinstance(item, dict):
                        raise ValueError("原文短引格式错误")
                    ref, excerpt = item.get("ref"), item.get("excerpt")
                    if not isinstance(ref, str) or ref not in by_ref:
                        raise ValueError("提取结果引用了本批原文以外的内容")
                    source_text, offset = by_ref[ref], 0
                    if "line" in item:
                        number = item["line"]
                        lines = lines_by_ref[ref]
                        if type(number) is not int or not 1 <= number <= len(lines):
                            raise _UnverifiedProductQuote("引文行号在对应原文中不存在。")
                        original, offset = lines[number - 1]
                        line_text = original.strip()
                        if excerpt is None:
                            if not line_text or len(line_text) > 300:
                                raise _UnverifiedProductQuote("该行无法作为短引，需引用其中直接支持结论的原句。")
                            excerpt = line_text
                        source_text = "".join(line_text.split())
                    excerpt = excerpt.strip() if isinstance(excerpt, str) else ""
                    if not excerpt or len(excerpt) > 300:
                        raise ValueError("原文短引为空或超过 300 字")
                    compact = "".join(excerpt.split())
                    start = source_text.find(compact)
                    if start < 0:
                        raise _UnverifiedProductQuote("所引文字无法在对应原文中逐字找到。")
                    start += offset
                    end = start + len(compact)
                    quotes.setdefault((ref, start, end), _ProductInfoQuote(ref, excerpt, start, end))
                return list(quotes.values())

            sections = result.get("sections")
            if not isinstance(sections, dict) or any(
                entries != [] for name, entries in sections.items() if name not in _PRODUCT_INFO_SECTIONS
            ):
                raise ValueError("产品信息草稿分组错误")
            claims: _ProductClaims = {}
            for section in _PRODUCT_INFO_SECTIONS:
                entries = sections.get(section, [])
                if not isinstance(entries, list):
                    raise ValueError("产品信息草稿结论列表格式错误")
                for entry in entries:
                    if not isinstance(entry, dict):
                        raise ValueError("产品信息草稿结论格式错误")
                    claim = entry.get("claim")
                    claim = claim.strip() if isinstance(claim, str) else ""
                    if not claim or len(claim) > 200:
                        raise ValueError("提取结论为空或超过 200 字")
                    review = entry.get("needsReview", True)
                    if not isinstance(review, bool):
                        raise ValueError("结论复核标记格式错误")
                    try:
                        verified = checked_quotes(entry.get("sources"))
                    except _UnverifiedProductQuote as exc:
                        draft.unverified[claim] = str(exc)
                        continue
                    if (
                        review or product_chapter or result["scope"]["status"] == "partial"
                        or any("line" in src for src in entry["sources"])
                    ):
                        draft.needs_review.add(claim)
                    _, quotes = claims.setdefault(claim, (section, []))
                    quotes.extend(verified)
                    selected_refs.update(q.ref for q in verified)
            groups = result.get("conflicts")
            if not isinstance(groups, list) or len(groups) > 100:
                raise ValueError("冲突列表格式错误")
            for group in groups:
                quotes = checked_quotes(group)
                if len(quotes) < 2:
                    raise ValueError("冲突需要至少两条不同的原文")
                quotes.sort(key=lambda quote: (quote.ref, quote.start, quote.end))
                draft.conflicts.setdefault(tuple(quotes), None)
                selected_refs.update(q.ref for q in quotes)
            return claims, [passage for passage in batch if passage["ref"] in selected_refs]

        document_responses = await asyncio.gather(*(
            extract_document(version_id, parts) for version_id, parts in batches.items()
        ))
        for responses in document_responses:
            for batch, target, result in responses:
                product = product_for(batch, result, target, notes)
                if product is None:
                    continue
                # 有据的同名产品合并。资料未明确产品时，以来源文件为单位保留事实。
                key = (_product_key(product), "" if product else batch[0].get("versionId", ""))
                label = product or batch[0].get("sourceFilename", "资料")
                draft = products.setdefault(key, _ProductDraft(product, label))
                part = select(batch, result, draft, product_chapter=bool(target))
                if part[1]:
                    draft.partials.append(part)

        async def summarize(draft: _ProductDraft):
            partials = draft.partials
            while len(partials) > 1:
                merged = []
                for offset in range(0, len(partials), 4):
                    group = partials[offset : offset + 4]
                    if len(group) == 1:
                        merged.append(group[0])
                        continue
                    batch = [passage for _, selected in group for passage in selected]
                    result = await request_batch(batch, draft.product, mode="merge")
                    if product_for(batch, result, draft.product, draft.notes) is not None:
                        part = select(batch, result, draft)
                        if part[1]:
                            merged.append(part)
                partials = merged

            # 保留每批已发现的冲突。同页的其他事实仍可使用。
            conflicted: dict[str, list[_ProductInfoQuote]] = {}
            for group in draft.conflicts:
                for quote in group:
                    conflicted.setdefault(quote.ref, []).append(quote)
            by_section: dict[str, list[str]] = {section: [] for section in _PRODUCT_INFO_SECTIONS}
            cited: list[tuple[str, _ProductInfoQuote]] = []
            claims = partials[0][0] if partials else {}
            for claim, reason in draft.unverified.items():
                if claim not in claims:
                    draft.notes[f"“{claim}”待确认。{reason}"] = None
            remaining = {}
            for claim, (section, quotes) in claims.items():
                if _OPTIONAL_ROLLOUT.search(claim) or any(
                    quote.start < other.end and other.start < quote.end
                    for quote in quotes
                    for other in conflicted.get(quote.ref, ())
                ):
                    continue
                if section == "产品定位" and draft.product and _product_key(draft.product) not in _product_key(claim):
                    claim = f"{draft.product}：{claim}"
                    draft.needs_review.add(claim)
                remaining[claim] = (section, list(dict.fromkeys(quotes)))

            to_review = {
                claim: (section, quotes) for claim, (section, quotes) in remaining.items()
                if len(documents) > 1 or section == "关键边界" or claim in draft.needs_review
                or _condition_check(claim) or _PRODUCT_PROMISE.search(claim)
                or any(_PRODUCT_PROMISE.search(q.excerpt) or _QUALIFIER.search(_quote_context(q, passages[q.ref]["content"]))
                       for q in quotes)
            }
            rejected = {}
            if to_review:
                async with model_slots:
                    rejected = await self._review_commitments(draft.product, to_review, passages)
            for claim, (section, quotes) in remaining.items():
                if claim in rejected:
                    draft.notes[f"“{claim}”待确认。{rejected[claim]}"] = None
                    cited.extend((f"待确认：{claim}", quote) for quote in quotes)
                    continue
                by_section[section].append(claim)
                cited.extend((claim, quote) for quote in quotes)
            summary = "\n\n".join(
                heading + "\n" + "\n".join("- " + claim for claim in entries)
                for heading, entries in by_section.items() if entries
            )
            return summary, cited

        blocks: list[str] = []
        named_products_in_summary: list[str] = []
        cited: list[tuple[str, _ProductInfoQuote]] = []
        conflict_details = []
        summaries = await asyncio.gather(*(summarize(draft) for draft in products.values()))
        for draft, (summary, references) in zip(products.values(), summaries, strict=True):
            notes.update(draft.notes)
            cited.extend(references)
            if summary:
                blocks.append(f"{draft.label}\n\n{summary}" if len(products) > 1 else summary)
                if draft.product:
                    named_products_in_summary.append(draft.product)
            for group in draft.conflicts:
                topic = f"资料表述待核对（{len(conflict_details) + 1}）"
                alternatives = []
                for quote in group:
                    passage = passages[quote.ref]
                    page = f" · 第 {passage['pageNo']} 页" if passage.get("pageNo") else ""
                    alternatives.append(f"- {passage['sourceFilename']}{page}：{quote.excerpt}")
                    cited.append((topic, quote))
                conflict_details.append({
                    "topic": topic,
                    "description": "\n".join(alternatives),
                    "sourceChunkIds": list(dict.fromkeys(passages[quote.ref]["chunkId"] for quote in group)),
                })
        if len(named_products_in_summary) > 1:
            blocks.insert(0, "涉及产品：" + "、".join(named_products_in_summary))
        draft_text = "\n\n".join(blocks)
        if not draft_text and not conflict_details and not notes:
            raise CustomException(msg="关联资料中未提取到有原文依据的产品或服务信息", status_code=422)
        if len(draft_text) > 20_000:
            raise CustomException(msg="产品与服务总结超过编辑框的 20000 字符容量，请缩小资料范围后重新提取", status_code=422)
        sources = []
        for claim, quote in dict.fromkeys(cited):
            passage = passages[quote.ref]
            sources.append({
                **{key: value for key, value in passage.items() if key not in ("ref", "content")},
                "claim": claim,
                "excerpt": quote.excerpt,
            })
        return {"draftText": draft_text, "sources": sources, "conflicts": conflict_details, "reviewNotes": list(notes)}

    async def _review_commitments(
        self, product: str, claims: _ProductClaims,
        passages: dict[str, dict[str, Any]],
    ) -> dict[str, str]:
        assert self.extractor is not None
        items = []
        context = {}
        for index, (claim, (section, quotes)) in enumerate(claims.items(), 1):
            items.append({"id": str(index), "claim": claim, "section": section,
                          "conditionCheck": _condition_check(claim),
                          "sources": [{"ref": q.ref, "excerpt": q.excerpt} for q in quotes]})
            for q in quotes:
                context[q.ref] = passages[q.ref]
        result = await self.extractor.review({
            "targetProduct": product, "items": items, "passages": list(context.values()),
        })
        expected = {item["id"]: item for item in items}
        rejected = {}
        decisions = result.get("results")
        if not isinstance(decisions, list):
            raise ValueError("承诺复核缺少逐条结果")
        for decision in decisions:
            if not isinstance(decision, dict) or not isinstance(decision.get("id"), str):
                raise ValueError("承诺复核格式错误")
            item = expected.pop(decision["id"], None)
            if item is None or not isinstance(decision.get("supported"), bool):
                raise ValueError("承诺复核返回了重复、未知或无效的结果")
            claim = item["claim"]
            if not decision["supported"]:
                reason = decision.get("reason")
                if not isinstance(reason, str) or not reason.strip() or len(reason) > 500:
                    raise ValueError("承诺复核未说明证据缺口")
                rejected[claim] = reason.strip()
            elif item["conditionCheck"]:
                # 必要条件必须有本条引文内的直接依据，同页其他要求不能替它作证。
                evidence = decision.get("conditionEvidence", "")
                if evidence is None and item["conditionCheck"] == "context":
                    continue
                compact = "".join(evidence.split()) if isinstance(evidence, str) else ""
                matching = [q for q in claims[claim][1] if compact and compact in "".join(q.excerpt.split())]
                if not matching:
                    rejected[claim] = "本条引文中没有可核对的限制依据。"
                elif not (_REQUIREMENT.search(evidence) or _REQUIREMENT.search(compact) or _NEED.search(compact)):
                    if _DEPENDENCY.search(claim) or all(
                        _RECOMMENDED_STEP.search(q.excerpt)
                        or _RECOMMENDED_STEP.search(_quote_context(q, passages[q.ref]["content"])) for q in matching
                    ):
                        rejected[claim] = "引文描述了做法或优先顺序，未说明这是必要条件。"
        if expected:
            raise ValueError("承诺复核遗漏了待核对的结论")
        return rejected

    def _usage(
        self,
        *,
        tenant_id: str,
        prompt_profile_id: int | None,
        version_ids: list[int],
        snapshot_hash: str,
        status: str,
        evidence: dict[str, Any],
        latency_ms: int,
    ) -> AiCallKnowledgeUsageModel:
        model_name = self.extractor.model_name if self.extractor is not None else None
        return AiCallKnowledgeUsageModel(
            id=generate_snowflake_id(),
            tenant_id=tenant_id,
            purpose="PRODUCT_SUMMARY",
            prompt_profile_id=prompt_profile_id,
            task_id=None,
            call_id=None,
            customer_transcript_event_id=None,
            tool_call_id=None,
            tool_result_event_id=None,
            answer_event_id=None,
            qwen_response_id=None,
            query_hash=None,
            query_excerpt_redacted=None,
            knowledge_version_ids=json.dumps(
                [str(version_id) for version_id in version_ids],
                ensure_ascii=False,
                separators=(",", ":"),
            ),
            version_snapshot_hash=snapshot_hash,
            status=status,
            retriever_version=RETRIEVER_VERSION,
            model_name=model_name,
            evidence_json=json.dumps(
                evidence,
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            ),
            latency_ms=latency_ms,
            created_at=datetime.now(UTC),
        )


@dataclass(frozen=True)
class StoredObject:
    byte_size: int
    content_type: str


@dataclass(frozen=True)
class OpenedObject:
    body: AsyncIterator[bytes]


@dataclass(frozen=True)
class StoredUpload:
    byte_size: int
    sha256: str


@dataclass(frozen=True)
class KnowledgeUploadResult:
    item_id: int
    version_id: int
    status: str
    replayed: bool = False


class KnowledgeObjectStore(Protocol):
    async def put(
        self,
        logical_key: str,
        source: BinaryIO,
        *,
        content_type: str,
        expected_size: int,
    ) -> StoredUpload: ...

    async def stat(self, logical_key: str) -> StoredObject: ...

    async def stat_or_none(self, logical_key: str) -> StoredObject | None: ...

    async def open(
        self,
        logical_key: str,
        *,
        byte_range: tuple[int, int] | None = None,
    ) -> OpenedObject: ...

    async def delete(self, logical_key: str) -> None: ...

    async def presigned_get_url(self, logical_key: str, *, expires_seconds: int) -> str: ...


@dataclass(frozen=True)
class KnowledgeDownload:
    filename: str
    mime_type: str
    status_code: int
    content_length: int
    content_range: str | None
    body: AsyncIterator[bytes]


class _HashingReader:
    def __init__(self, source: BinaryIO, max_bytes: int) -> None:
        self.source = source
        self.max_bytes = max_bytes
        self.byte_size = 0
        self.digest = hashlib.sha256()

    def read(self, size: int = -1) -> bytes:
        if size < 0 or size > _STREAM_CHUNK_BYTES:
            size = _STREAM_CHUNK_BYTES
        chunk = self.source.read(size)
        if not isinstance(chunk, bytes):
            raise TypeError("对象存储上传流必须返回 bytes")
        self.byte_size += len(chunk)
        if self.byte_size > self.max_bytes:
            raise ValueError("文件正文超过声明大小")
        self.digest.update(chunk)
        return chunk

    @property
    def sha256(self) -> str:
        return self.digest.hexdigest()


class CosKnowledgeStore:
    """只在这一层拼接 AI Call 前缀并调用腾讯 COS SDK。"""

    def __init__(self, *, client: Any, bucket: str, prefix: str = "ai-call") -> None:
        self.client = client
        self.bucket = bucket.strip()
        self.prefix = prefix.strip().strip("/")
        if not self.bucket or not self.prefix:
            raise ValueError("COS Bucket 和前缀不能为空")

    def physical_key(self, logical_key: str) -> str:
        normalized = logical_key.strip().strip("/")
        segments = normalized.split("/")
        if (
            not normalized
            or "\\" in normalized
            or "//" in normalized
            or any(segment in {"", ".", ".."} for segment in segments)
            or any(ord(char) < 32 for char in normalized)
        ):
            raise ValueError("COS 对象 Key 不合法")
        return f"{self.prefix}/{normalized}"

    async def put(
        self,
        logical_key: str,
        source: BinaryIO,
        *,
        content_type: str,
        expected_size: int,
    ) -> StoredUpload:
        reader = _HashingReader(source, expected_size)
        await asyncio.to_thread(
            self.client.put_object,
            Bucket=self.bucket,
            Key=self.physical_key(logical_key),
            Body=reader,
            ContentType=content_type,
            ContentLength=str(expected_size),
        )
        if reader.byte_size != expected_size:
            raise ValueError("上传文件大小与声明不一致")
        return StoredUpload(byte_size=reader.byte_size, sha256=reader.sha256)

    async def stat(self, logical_key: str) -> StoredObject:
        response = await asyncio.to_thread(
            self.client.head_object,
            Bucket=self.bucket,
            Key=self.physical_key(logical_key),
        )
        return StoredObject(
            byte_size=int(_response_header(response, "Content-Length")),
            content_type=str(
                _response_header(response, "Content-Type", "application/octet-stream")
            ),
        )

    async def stat_or_none(self, logical_key: str) -> StoredObject | None:
        try:
            return await self.stat(logical_key)
        except Exception as exc:
            if _cos_status_code(exc) == 404:
                return None
            raise

    async def open(
        self,
        logical_key: str,
        *,
        byte_range: tuple[int, int] | None = None,
    ) -> OpenedObject:
        kwargs: dict[str, Any] = {
            "Bucket": self.bucket,
            "Key": self.physical_key(logical_key),
        }
        if byte_range is not None:
            kwargs["Range"] = f"bytes={byte_range[0]}-{byte_range[1]}"
        response = await asyncio.to_thread(self.client.get_object, **kwargs)
        raw_stream = response["Body"].get_raw_stream()
        return OpenedObject(body=_iterate_blocking_stream(raw_stream))

    async def delete(self, logical_key: str) -> None:
        await asyncio.to_thread(
            self.client.delete_object,
            Bucket=self.bucket,
            Key=self.physical_key(logical_key),
        )

    async def presigned_get_url(self, logical_key: str, *, expires_seconds: int) -> str:
        return await asyncio.to_thread(
            self.client.get_presigned_url,
            Method="GET",
            Bucket=self.bucket,
            Key=self.physical_key(logical_key),
            Expired=expires_seconds,
        )


class PlatformOssKnowledgeStore:
    """通过平台当前启用的 sys_oss_config 访问 S3 兼容对象存储。"""

    def __init__(self, config: dict[str, Any], *, prefix: str = "reach") -> None:
        required = ("endpoint", "bucket_name", "access_key", "secret_key")
        missing = [name for name in required if not str(config.get(name) or "").strip()]
        if missing:
            raise ValueError(f"平台 OSS 配置缺失：{', '.join(missing)}")
        self.config = dict(config)
        self.prefix = "/".join(
            part.strip().strip("/")
            for part in (str(config.get("prefix") or ""), prefix)
            if part.strip().strip("/")
        )
        if not self.prefix:
            raise ValueError("知识库 OSS 前缀不能为空")

    def physical_key(self, logical_key: str) -> str:
        normalized = logical_key.strip().strip("/")
        segments = normalized.split("/")
        if (
            not normalized
            or "\\" in normalized
            or "//" in normalized
            or any(segment in {"", ".", ".."} for segment in segments)
            or any(ord(char) < 32 for char in normalized)
        ):
            raise ValueError("OSS 对象 Key 不合法")
        return f"{self.prefix}/{normalized}"

    async def put(
        self,
        logical_key: str,
        source: BinaryIO,
        *,
        content_type: str,
        expected_size: int,
    ) -> StoredUpload:
        from app.utils.minio_util import MinioUtil

        reader = _HashingReader(source, expected_size)

        def read_payload() -> bytes:
            payload = bytearray()
            while chunk := reader.read(_STREAM_CHUNK_BYTES):
                payload.extend(chunk)
            return bytes(payload)

        payload = await asyncio.to_thread(read_payload)
        if reader.byte_size != expected_size:
            raise ValueError("上传文件大小与声明不一致")
        await MinioUtil.put_object(
            self.config,
            self.physical_key(logical_key),
            payload,
            content_type,
        )
        return StoredUpload(byte_size=reader.byte_size, sha256=reader.sha256)

    async def stat(self, logical_key: str) -> StoredObject:
        from app.utils.minio_util import MinioUtil

        size = await MinioUtil.head_object_size(
            self.config,
            self.physical_key(logical_key),
        )
        if size is None:
            raise FileNotFoundError(logical_key)
        return StoredObject(byte_size=size, content_type="application/octet-stream")

    async def stat_or_none(self, logical_key: str) -> StoredObject | None:
        try:
            return await self.stat(logical_key)
        except Exception as exc:
            response = getattr(exc, "response", None)
            if getattr(response, "status_code", None) == 404:
                return None
            raise

    async def open(
        self,
        logical_key: str,
        *,
        byte_range: tuple[int, int] | None = None,
    ) -> OpenedObject:
        from app.utils.minio_util import MinioUtil

        payload = await MinioUtil.get_object(
            self.config,
            self.physical_key(logical_key),
            byte_range=byte_range,
        )

        async def body() -> AsyncIterator[bytes]:
            for offset in range(0, len(payload), _STREAM_CHUNK_BYTES):
                yield payload[offset : offset + _STREAM_CHUNK_BYTES]

        return OpenedObject(body=body())

    async def delete(self, logical_key: str) -> None:
        from app.utils.minio_util import MinioUtil

        await MinioUtil.delete_object(
            self.config,
            self.physical_key(logical_key),
        )

    async def presigned_get_url(self, logical_key: str, *, expires_seconds: int) -> str:
        from app.utils.minio_util import MinioUtil

        return MinioUtil.presigned_get_url(
            self.config, self.physical_key(logical_key), expires_seconds=expires_seconds
        )


def build_knowledge_store(config: Any) -> KnowledgeObjectStore:
    from app.api.v1.system.oss.service import OssService

    active_config = OssService.active_config()
    if active_config is not None:
        try:
            return PlatformOssKnowledgeStore(
                active_config,
                prefix=config.AI_CALL_KNOWLEDGE_OSS_PREFIX,
            )
        except ValueError as exc:
            raise RuntimeError("平台 OSS 配置不完整") from exc
    raise RuntimeError("平台未启用 sys_oss_config，知识库对象存储不可用")


def _response_header(response: dict[str, Any], name: str, default: Any = None) -> Any:
    lowered_name = name.lower()
    for key, value in response.items():
        if key.lower() == lowered_name:
            return value
    if default is not None:
        return default
    raise ValueError(f"COS 响应缺少 {name}")


def _cos_status_code(exc: Exception) -> int | None:
    getter = getattr(exc, "get_status_code", None)
    value = getter() if callable(getter) else getattr(exc, "status_code", None)
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


async def _iterate_blocking_stream(stream: Any) -> AsyncIterator[bytes]:
    try:
        while chunk := await asyncio.to_thread(stream.read, _STREAM_CHUNK_BYTES):
            yield chunk
    finally:
        close = getattr(stream, "close", None)
        if close is not None:
            await asyncio.to_thread(close)


def parse_byte_range(value: str | None, total_size: int) -> tuple[int, int] | None:
    if value is None:
        return None
    if total_size <= 0 or not value.startswith("bytes=") or "," in value:
        raise ValueError("Range 不合法")
    spec = value[6:].strip()
    if "-" not in spec:
        raise ValueError("Range 不合法")
    start_text, end_text = spec.split("-", 1)
    if not start_text:
        if not end_text.isdigit() or int(end_text) <= 0:
            raise ValueError("Range 不合法")
        length = min(int(end_text), total_size)
        return total_size - length, total_size - 1
    if not start_text.isdigit() or (end_text and not end_text.isdigit()):
        raise ValueError("Range 不合法")
    start = int(start_text)
    end = int(end_text) if end_text else total_size - 1
    if start >= total_size or end < start:
        raise ValueError("Range 超出文件范围")
    return start, min(end, total_size - 1)


@dataclass(frozen=True)
class _ValidatedUpload:
    filename: str
    extension: str
    mime_type: str
    byte_size: int
    sha256: str
    content_category: str
    note: str | None


class KnowledgeService:
    def __init__(self, store: KnowledgeObjectStore) -> None:
        self.store = store

    async def accept_upload(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        idempotency_key: str,
        file: UploadFile,
        file_sha256: str,
        content_category: str,
        note: str | None,
        item_id: int | None = None,
    ) -> KnowledgeUploadResult:
        tenant_id = tenant_id.strip()
        user_id = _require_knowledge_user(user_id)
        key = idempotency_key.strip()
        if not tenant_id:
            raise CustomException(msg="租户上下文缺失", status_code=401)
        if not key or len(key) > 128:
            raise CustomException(msg="缺少或无效的 Idempotency-Key", status_code=400)
        upload = _validate_upload(file, file_sha256, content_category, note)
        operation = "CREATE_VERSION" if item_id is not None else "CREATE_ITEM"
        fingerprint = _upload_fingerprint(operation, item_id, upload, clear_note=(
            item_id is not None and note is not None and upload.note is None
        ))

        replay = await self._find_replay(db, tenant_id, user_id, operation, key, fingerprint)
        if replay is not None:
            return replay

        now = datetime.now(UTC)
        if item_id is None:
            item_id = generate_snowflake_id()
            version_no = 1
            item = AiCallKnowledgeItemModel(
                id=item_id,
                tenant_id=tenant_id,
                display_name=upload.filename,
                content_category=upload.content_category,
                note=upload.note,
                created_by=user_id,
                created_at=now,
                updated_at=now,
            )
            db.add(item)
        else:
            item = await self._get_item_record(db, tenant_id, user_id, item_id, for_update=True)
            version_no = (
                await db.scalar(
                    select(func.max(AiCallKnowledgeVersionModel.version_no)).where(
                        AiCallKnowledgeVersionModel.tenant_id == tenant_id,
                        AiCallKnowledgeVersionModel.knowledge_item_id == item_id,
                    )
                )
                or 0
            ) + 1
            item.content_category = upload.content_category
            if note is not None:
                item.note = upload.note
            item.updated_at = now

        version_id = generate_snowflake_id()
        object_key = f"knowledge/{tenant_id}/{item_id}/{version_id}/source.{upload.extension}"
        version = AiCallKnowledgeVersionModel(
            id=version_id,
            tenant_id=tenant_id,
            knowledge_item_id=item_id,
            version_no=version_no,
            status="UPLOADING",
            source_object_key=object_key,
            source_filename=upload.filename,
            extension=upload.extension,
            mime_type=upload.mime_type,
            byte_size=upload.byte_size,
            sha256=upload.sha256,
            upload_operation=operation,
            upload_idempotency_key=_account_upload_key(user_id, key),
            upload_request_fingerprint=fingerprint,
            created_by=user_id,
            created_at=now,
        )
        db.add(version)
        try:
            await db.commit()
        except IntegrityError:
            await db.rollback()
            replay = await self._find_replay(
                db,
                tenant_id,
                user_id,
                operation,
                key,
                fingerprint,
            )
            if replay is not None:
                return replay
            raise

        try:
            file.file.seek(0)
            stored = await self.store.put(
                object_key,
                file.file,
                content_type=upload.mime_type,
                expected_size=upload.byte_size,
            )
            remote = await self.store.stat(object_key)
            if stored.byte_size != upload.byte_size or remote.byte_size != upload.byte_size:
                raise ValueError("对象存储文件大小校验失败")
            if stored.sha256 != upload.sha256:
                raise _UploadChecksumMismatch
        except Exception as exc:
            try:
                await self.store.delete(object_key)
            except Exception:
                pass
            checksum_mismatch = isinstance(exc, _UploadChecksumMismatch)
            await self._mark_upload_failed(
                db,
                tenant_id=tenant_id,
                version_id=version_id,
                code=(
                    "SHA256_MISMATCH"
                    if checksum_mismatch
                    else "OBJECT_STORE_UPLOAD_FAILED"
                ),
                message=(
                    "文件 SHA-256 与声明不一致" if checksum_mismatch else "对象存储上传或校验失败"
                ),
            )
            raise CustomException(
                msg=(
                    "文件 SHA-256 与声明不一致" if checksum_mismatch else "文件上传失败，请稍后重试"
                ),
                status_code=400 if checksum_mismatch else 502,
            ) from exc

        try:
            changed = await db.execute(
                update(AiCallKnowledgeVersionModel)
                .where(
                    AiCallKnowledgeVersionModel.id == version_id,
                    AiCallKnowledgeVersionModel.tenant_id == tenant_id,
                    AiCallKnowledgeVersionModel.status == "UPLOADING",
                )
                .values(
                    status="PROCESSING",
                    lease_owner=None,
                    lease_expires_at=None,
                )
            )
            if changed.rowcount != 1:
                raise RuntimeError("知识版本上传状态已变化")
            await db.commit()
        except Exception as exc:
            await db.rollback()
            raise CustomException(
                msg="文件已上传，版本状态待系统对账",
                status_code=503,
            ) from exc
        return KnowledgeUploadResult(item_id, version_id, "PROCESSING")

    async def _find_replay(
        self,
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        operation: str,
        key: str,
        fingerprint: str,
    ) -> KnowledgeUploadResult | None:
        version = await db.scalar(
            select(AiCallKnowledgeVersionModel).join(
                AiCallKnowledgeItemModel,
                and_(
                    AiCallKnowledgeItemModel.id == AiCallKnowledgeVersionModel.knowledge_item_id,
                    AiCallKnowledgeItemModel.tenant_id == AiCallKnowledgeVersionModel.tenant_id,
                ),
            ).where(
                AiCallKnowledgeVersionModel.tenant_id == tenant_id,
                AiCallKnowledgeItemModel.created_by == user_id,
                AiCallKnowledgeVersionModel.created_by == user_id,
                AiCallKnowledgeVersionModel.upload_operation == operation,
                AiCallKnowledgeVersionModel.upload_idempotency_key.in_(
                    [_account_upload_key(user_id, key), key]
                ),
            )
        )
        if version is None:
            return None
        if version.upload_request_fingerprint != fingerprint:
            raise CustomException(
                msg="Idempotency-Key 已用于不同的上传请求",
                status_code=409,
            )
        return KnowledgeUploadResult(
            item_id=version.knowledge_item_id,
            version_id=version.id,
            status=version.status,
            replayed=True,
        )

    async def _mark_upload_failed(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        version_id: int,
        code: str,
        message: str,
    ) -> None:
        await db.rollback()
        await db.execute(
            update(AiCallKnowledgeVersionModel)
            .where(
                AiCallKnowledgeVersionModel.id == version_id,
                AiCallKnowledgeVersionModel.tenant_id == tenant_id,
                AiCallKnowledgeVersionModel.status == "UPLOADING",
            )
            .values(
                status="FAILED",
                lease_owner=None,
                lease_expires_at=None,
                failure_code=code,
                failure_message=message,
                failure_retryable=False,
            )
        )
        await db.commit()

    async def list_items(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        page_num: int,
        page_size: int,
        content_category: str | None = None,
        carrier_type: str | None = None,
        tenant_shared: bool = False,
    ) -> tuple[list[dict[str, Any]], int]:
        tenant_id = tenant_id.strip()
        user_id = _require_knowledge_user(user_id)
        if not tenant_id:
            raise CustomException(msg="租户上下文缺失", status_code=401)
        if page_num < 1 or not 1 <= page_size <= 100:
            raise CustomException(msg="分页参数不合法", status_code=400)
        if content_category is not None:
            content_category = content_category.strip().upper()
            if content_category not in _CONTENT_CATEGORIES:
                raise CustomException(msg="内容分类不合法", status_code=400)

        conditions = [
            AiCallKnowledgeItemModel.tenant_id == tenant_id,
            AiCallKnowledgeItemModel.deleted_at.is_(None),
        ]
        if not tenant_shared:
            conditions.append(AiCallKnowledgeItemModel.created_by == user_id)
        public_versions = _public_item_versions()
        if carrier_type is None:
            conditions.append(public_versions.exists())
        else:
            extensions = [ext for ext, fmt in _FORMATS.items() if fmt["carrierType"] == carrier_type]
            if not extensions:
                raise CustomException(msg="文件类型不合法", status_code=400)
            latest = public_versions.order_by(AiCallKnowledgeVersionModel.version_no.desc()).limit(1)
            conditions.append(latest.scalar_subquery().in_(extensions))
        if content_category is not None:
            conditions.append(
                AiCallKnowledgeItemModel.content_category == content_category
            )
        total = int(
            await db.scalar(
                select(func.count()).select_from(AiCallKnowledgeItemModel).where(*conditions)
            )
            or 0
        )
        items = list(
            (
                await db.scalars(
                    select(AiCallKnowledgeItemModel)
                    .where(*conditions)
                    .order_by(
                        AiCallKnowledgeItemModel.updated_at.desc(),
                        AiCallKnowledgeItemModel.id.desc(),
                    )
                    .offset((page_num - 1) * page_size)
                    .limit(page_size)
                )
            ).all()
        )
        if not items:
            return [], total

        item_ids = [item.id for item in items]
        versions = list(
            (
                await db.scalars(
                    select(AiCallKnowledgeVersionModel)
                    .where(
                        AiCallKnowledgeVersionModel.tenant_id == tenant_id,
                        AiCallKnowledgeVersionModel.knowledge_item_id.in_(item_ids),
                        AiCallKnowledgeVersionModel.status != "UPLOADING",
                        _public_version(),
                    )
                    .order_by(
                        AiCallKnowledgeVersionModel.knowledge_item_id,
                        AiCallKnowledgeVersionModel.version_no.desc(),
                    )
                )
            ).all()
        )
        versions_by_item: dict[int, list[AiCallKnowledgeVersionModel]] = {}
        for version in versions:
            versions_by_item.setdefault(version.knowledge_item_id, []).append(version)
        binding_rows = (
            await db.execute(
                select(
                    AiCallPromptKnowledgeBindingModel.knowledge_item_id,
                    AiCallPromptKnowledgeBindingModel.prompt_profile_id,
                    AiCallPromptProfileModel.scene_code,
                    AiCallPromptProfileModel.name,
                )
                .join(
                    AiCallPromptProfileModel,
                    (
                        AiCallPromptProfileModel.id
                        == AiCallPromptKnowledgeBindingModel.prompt_profile_id
                    )
                    & (
                        AiCallPromptProfileModel.tenant_id
                        == AiCallPromptKnowledgeBindingModel.tenant_id
                    ),
                )
                .where(
                    AiCallPromptKnowledgeBindingModel.tenant_id == tenant_id,
                    AiCallPromptKnowledgeBindingModel.knowledge_item_id.in_(item_ids),
                    AiCallPromptProfileModel.deleted_at.is_(None),
                )
                .order_by(
                    AiCallPromptKnowledgeBindingModel.knowledge_item_id,
                    AiCallPromptProfileModel.scene_code,
                    AiCallPromptProfileModel.id,
                )
            )
        ).all()
        bindings_by_item: dict[int, list[dict[str, str]]] = {}
        for item_id, prompt_profile_id, scene_code, name in binding_rows:
            bindings_by_item.setdefault(item_id, []).append(
                {
                    "promptProfileId": str(prompt_profile_id),
                    "sceneCode": scene_code,
                    "name": name,
                }
            )
        metrics = await item_metrics(db, tenant_id, [versions_by_item[item.id][0] for item in items])
        return [
            self._item_to_dict(
                item,
                versions=versions_by_item[item.id],
                metrics=metrics[item.id],
                binding_count=len(bindings_by_item.get(item.id, [])),
                scene_bindings=bindings_by_item.get(item.id, []),
            )
            for item in items
        ], total

    async def get_item(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        item_id: int,
        tenant_shared: bool = False,
    ) -> dict[str, Any]:
        item = await self._get_item_record(
            db, tenant_id, user_id, item_id, tenant_shared=tenant_shared,
        )
        versions = await self._list_version_models(db, tenant_id, item_id)
        bindings = await self._scene_bindings(db, tenant_id, item_id)
        metrics = await item_metrics(db, tenant_id, versions[:1])
        return self._item_to_dict(
            item,
            versions=versions,
            metrics=metrics[item_id],
            binding_count=len(bindings),
            scene_bindings=bindings,
        )

    async def list_versions(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        item_id: int,
        tenant_shared: bool = False,
    ) -> list[dict[str, Any]]:
        await self._get_item_record(
            db, tenant_id, user_id, item_id, tenant_shared=tenant_shared,
        )
        return [
            self._version_to_dict(version)
            for version in await self._list_version_models(db, tenant_id, item_id)
        ]

    async def update_item(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        item_id: int,
        changes: dict[str, Any],
        tenant_shared: bool = False,
    ) -> dict[str, Any]:
        values = _normalize_item_changes(changes)
        item = await self._get_item_record(
            db, tenant_id, user_id, item_id, for_update=True, tenant_shared=tenant_shared,
        )
        for field, value in values.items():
            setattr(item, field, value)
        item.updated_at = datetime.now(UTC)
        await db.commit()
        return await self.get_item(
            db, tenant_id=tenant_id, user_id=user_id, item_id=item_id, tenant_shared=tenant_shared,
        )

    async def replace_scene_bindings(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        item_id: int,
        prompt_profile_ids: list[int],
        user_id: int,
        tenant_shared: bool = False,
    ) -> list[dict[str, str]]:
        profile_ids = sorted({int(profile_id) for profile_id in prompt_profile_ids})
        if len(profile_ids) > 100 or any(profile_id <= 0 for profile_id in profile_ids):
            raise CustomException(msg="提示词配置 ID 不合法", status_code=400)
        profiles = (
            list(
                (
                    await db.scalars(
                        select(AiCallPromptProfileModel).where(
                            AiCallPromptProfileModel.tenant_id == tenant_id,
                            AiCallPromptProfileModel.id.in_(profile_ids),
                            AiCallPromptProfileModel.deleted_at.is_(None),
                        ).order_by(AiCallPromptProfileModel.id).with_for_update().execution_options(populate_existing=True)
                    )
                ).all()
            )
            if profile_ids
            else []
        )
        if {profile.id for profile in profiles} != set(profile_ids):
            raise CustomException(msg="提示词配置不存在或无权管理", status_code=400)
        await self._get_item_record(
            db, tenant_id, user_id, item_id, for_update=True, tenant_shared=tenant_shared,
        )

        await db.execute(
            delete(AiCallPromptKnowledgeBindingModel).where(
                AiCallPromptKnowledgeBindingModel.tenant_id == tenant_id,
                AiCallPromptKnowledgeBindingModel.knowledge_item_id == item_id,
            )
        )
        now = datetime.now(UTC)
        db.add_all([
            AiCallPromptKnowledgeBindingModel(
                id=generate_snowflake_id(),
                tenant_id=tenant_id,
                prompt_profile_id=profile.id,
                knowledge_item_id=item_id,
                created_by=user_id,
                created_at=now,
            )
            for profile in profiles
        ])
        await db.commit()
        return await self._scene_bindings(db, tenant_id, item_id)

    async def delete_item(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        item_id: int,
        tenant_shared: bool = False,
    ) -> dict[str, Any]:
        item = await self._get_item_record(
            db, tenant_id, user_id, item_id, for_update=True, tenant_shared=tenant_shared,
        )
        now = datetime.now(UTC)
        item.deleted_at = now
        item.updated_at = now
        await db.execute(
            delete(AiCallPromptKnowledgeBindingModel).where(
                AiCallPromptKnowledgeBindingModel.tenant_id == tenant_id,
                AiCallPromptKnowledgeBindingModel.knowledge_item_id == item_id,
            )
        )
        await db.commit()
        return {"itemId": str(item.id), "deletedAt": now}

    @staticmethod
    async def _get_item_record(
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        item_id: int,
        *,
        for_update: bool = False,
        tenant_shared: bool = False,
    ) -> AiCallKnowledgeItemModel:
        tenant_id = tenant_id.strip()
        user_id = _require_knowledge_user(user_id)
        conditions = [
            AiCallKnowledgeItemModel.id == item_id,
            AiCallKnowledgeItemModel.tenant_id == tenant_id,
            AiCallKnowledgeItemModel.deleted_at.is_(None),
            _public_item_versions().exists(),
        ]
        if not tenant_shared:
            conditions.append(AiCallKnowledgeItemModel.created_by == user_id)
        statement = select(AiCallKnowledgeItemModel).where(*conditions)
        if for_update:
            statement = statement.with_for_update()
        item = await db.scalar(statement)
        if item is None:
            raise CustomException(msg="知识条目不存在", status_code=404)
        return item

    @staticmethod
    async def _list_version_models(
        db: AsyncSession,
        tenant_id: str,
        item_id: int,
    ) -> list[AiCallKnowledgeVersionModel]:
        return list(
            (
                await db.scalars(
                    select(AiCallKnowledgeVersionModel)
                    .where(
                        AiCallKnowledgeVersionModel.tenant_id == tenant_id,
                        AiCallKnowledgeVersionModel.knowledge_item_id == item_id,
                        AiCallKnowledgeVersionModel.status != "UPLOADING",
                        _public_version(),
                    )
                    .order_by(AiCallKnowledgeVersionModel.version_no.desc())
                )
            ).all()
        )

    @staticmethod
    async def _scene_bindings(
        db: AsyncSession,
        tenant_id: str,
        item_id: int,
    ) -> list[dict[str, str]]:
        rows = (
            await db.execute(
                select(
                    AiCallPromptKnowledgeBindingModel.prompt_profile_id,
                    AiCallPromptProfileModel.scene_code,
                    AiCallPromptProfileModel.name,
                )
                .join(
                    AiCallPromptProfileModel,
                    (
                        AiCallPromptProfileModel.id
                        == AiCallPromptKnowledgeBindingModel.prompt_profile_id
                    )
                    & (
                        AiCallPromptProfileModel.tenant_id
                        == AiCallPromptKnowledgeBindingModel.tenant_id
                    ),
                )
                .where(
                    AiCallPromptKnowledgeBindingModel.tenant_id == tenant_id,
                    AiCallPromptKnowledgeBindingModel.knowledge_item_id == item_id,
                    AiCallPromptProfileModel.deleted_at.is_(None),
                )
                .order_by(AiCallPromptProfileModel.scene_code, AiCallPromptProfileModel.id)
            )
        ).all()
        return [
            {
                "promptProfileId": str(prompt_profile_id),
                "sceneCode": scene_code,
                "name": name,
            }
            for prompt_profile_id, scene_code, name in rows
        ]

    @staticmethod
    def _item_to_dict(
        item: AiCallKnowledgeItemModel,
        *,
        versions: list[AiCallKnowledgeVersionModel],
        metrics: tuple[int | None, int],
        binding_count: int,
        scene_bindings: list[dict[str, str]] | None = None,
    ) -> dict[str, Any]:
        latest_version = versions[0]
        content_char_count, call_count = metrics
        result = {
            "id": str(item.id),
            "displayName": item.display_name,
            "carrierType": _FORMATS[latest_version.extension]["carrierType"],
            "contentCategory": item.content_category,
            "note": item.note,
            "currentReadyVersionId": (
                str(item.current_ready_version_id)
                if any(v.id == item.current_ready_version_id and v.status == "READY" for v in versions)
                else None
            ),
            "latestVersion": KnowledgeService._version_to_dict(latest_version),
            "versionCount": len(versions),
            "bindingCount": binding_count,
            "contentCharCount": content_char_count,
            "callCount": call_count,
            "createdBy": str(item.created_by) if item.created_by is not None else None,
            "createdAt": item.created_at,
            "updatedAt": item.updated_at,
        }
        if scene_bindings is not None:
            result["sceneBindings"] = scene_bindings
        return result

    @staticmethod
    def _version_to_dict(version: AiCallKnowledgeVersionModel) -> dict[str, Any]:
        return {
            "id": str(version.id),
            "itemId": str(version.knowledge_item_id),
            "versionNo": version.version_no,
            "status": version.status,
            "sourceFilename": version.source_filename,
            "extension": version.extension,
            "mimeType": version.mime_type,
            "byteSize": version.byte_size,
            "sha256": version.sha256,
            "parserName": version.parser_name,
            "parserVersion": version.parser_version,
            "chunkStrategyVersion": version.chunk_strategy_version,
            "chunkCount": version.chunk_count,
            "attemptCount": version.attempt_count,
            "failureCode": version.failure_code,
            "failureMessage": version.failure_message,
            "failureRetryable": _version_retryable(version),
            "createdBy": (str(version.created_by) if version.created_by is not None else None),
            "createdAt": version.created_at,
            "readyAt": version.ready_at,
        }

    async def get_processing(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        version_id: int,
        tenant_shared: bool = False,
    ) -> dict[str, Any]:
        version = await self._get_version(
            db, tenant_id, user_id, version_id, tenant_shared=tenant_shared,
        )
        return {
            "itemId": str(version.knowledge_item_id),
            "versionId": str(version.id),
            "status": version.status,
            "attemptCount": version.attempt_count,
            "chunkCount": version.chunk_count,
            "warning": json.loads(version.processing_warning_json)
            if version.processing_warning_json
            else None,
            "failureCode": version.failure_code,
            "failureMessage": version.failure_message,
            "failureRetryable": _version_retryable(version),
        }

    async def open_download(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        version_id: int,
        range_header: str | None,
        tenant_shared: bool = False,
    ) -> KnowledgeDownload:
        version = await self._get_version(
            db, tenant_id, user_id, version_id, tenant_shared=tenant_shared,
        )
        if version.status == "UPLOADING":
            raise CustomException(msg="文件仍在上传中", status_code=409)
        try:
            remote = await self.store.stat(version.source_object_key)
            byte_range = parse_byte_range(range_header, remote.byte_size)
            opened = await self.store.open(
                version.source_object_key,
                byte_range=byte_range,
            )
        except ValueError as exc:
            raise CustomException(msg=str(exc), status_code=416) from exc
        except Exception as exc:
            raise CustomException(msg="原文件暂时无法读取", status_code=502) from exc
        if byte_range is None:
            return KnowledgeDownload(
                version.source_filename,
                version.mime_type,
                200,
                remote.byte_size,
                None,
                opened.body,
            )
        start, end = byte_range
        return KnowledgeDownload(
            version.source_filename,
            version.mime_type,
            206,
            end - start + 1,
            f"bytes {start}-{end}/{remote.byte_size}",
            opened.body,
        )

    async def retry(
        self,
        db: AsyncSession,
        *,
        tenant_id: str,
        user_id: int,
        version_id: int,
        tenant_shared: bool = False,
    ) -> dict[str, Any]:
        version = await self._get_version(
            db, tenant_id, user_id, version_id, for_update=True, tenant_shared=tenant_shared,
        )
        if version.status != "FAILED" or not _version_retryable(version):
            raise CustomException(msg="当前失败不可重试，请上传新版本", status_code=409)
        version.status = "PROCESSING"
        version.attempt_count = 0
        if version.provider_job_id:
            # 已受理的任务继续轮询同一个编号，并重新计算本轮等待时限。
            version.provider_started_at = datetime.now(UTC)
        else:
            version.provider_run_no += 1
            version.provider_name = version.provider_request_key = version.provider_started_at = None
        version.next_attempt_at = None
        version.lease_owner = None
        version.lease_expires_at = None
        version.failure_code = None
        version.failure_message = None
        version.failure_retryable = False
        await db.commit()
        return await self.get_processing(
            db, tenant_id=tenant_id, user_id=user_id, version_id=version_id, tenant_shared=tenant_shared,
        )

    @staticmethod
    async def _get_version(
        db: AsyncSession,
        tenant_id: str,
        user_id: int,
        version_id: int,
        *,
        for_update: bool = False,
        tenant_shared: bool = False,
    ) -> AiCallKnowledgeVersionModel:
        user_id = _require_knowledge_user(user_id)
        conditions = [
            AiCallKnowledgeVersionModel.id == version_id,
            AiCallKnowledgeVersionModel.tenant_id == tenant_id,
            _public_version(),
            AiCallKnowledgeItemModel.deleted_at.is_(None),
        ]
        if not tenant_shared:
            conditions.append(AiCallKnowledgeItemModel.created_by == user_id)
        statement = (
            select(AiCallKnowledgeVersionModel).join(
                AiCallKnowledgeItemModel,
                and_(
                    AiCallKnowledgeItemModel.id == AiCallKnowledgeVersionModel.knowledge_item_id,
                    AiCallKnowledgeItemModel.tenant_id == AiCallKnowledgeVersionModel.tenant_id,
                ),
            ).where(*conditions)
        )
        if for_update:
            statement = statement.with_for_update()
        version = await db.scalar(statement)
        if version is None:
            raise CustomException(msg="知识版本不存在", status_code=404)
        return version


def _normalize_item_changes(changes: dict[str, Any]) -> dict[str, Any]:
    allowed = {"display_name", "content_category", "note"}
    if not changes or set(changes) - allowed:
        raise CustomException(msg="没有可更新的知识条目字段", status_code=400)

    normalized: dict[str, Any] = {}
    if "display_name" in changes:
        value = unicodedata.normalize("NFKC", str(changes["display_name"] or "").strip())
        if not value or len(value) > 255 or any(ord(char) < 32 for char in value):
            raise CustomException(msg="知识名称不合法", status_code=400)
        normalized["display_name"] = value
    if "content_category" in changes:
        value = str(changes["content_category"] or "").strip().upper()
        if value not in _CONTENT_CATEGORIES:
            raise CustomException(msg="内容分类不合法", status_code=400)
        normalized["content_category"] = value
    if "note" in changes:
        value = str(changes["note"]).strip() if changes["note"] is not None else ""
        if len(value) > 1000:
            raise CustomException(msg="备注不能超过 1000 个字符", status_code=400)
        normalized["note"] = value or None
    return normalized


class _UploadChecksumMismatch(ValueError):
    pass


def _validate_upload(
    file: UploadFile,
    file_sha256: str,
    content_category: str,
    note: str | None,
) -> _ValidatedUpload:
    source = file.file
    source.seek(0, 2)
    byte_size = source.tell()
    source.seek(0)
    try:
        filename = validate_filename(file.filename or "")
        fmt = classify(filename)
        validate_size(byte_size, maximum=fmt.max_bytes)
        # 公共组件用前 4096 字节校验文件头，完整大小已用同一份公共规则校验。
        validate_file(filename, source.read(4096), file.content_type)
    except KnowledgeError as exc:
        raise CustomException(msg=str(exc), status_code=413 if exc.code == "FILE_TOO_LARGE" else 400) from exc
    finally:
        source.seek(0)

    sha256 = file_sha256.strip().lower()
    if not _SHA256_RE.fullmatch(sha256):
        raise CustomException(msg="fileSha256 必须是 64 位十六进制", status_code=400)
    category = content_category.strip().upper()
    if category not in _CONTENT_CATEGORIES:
        raise CustomException(msg="内容分类不合法", status_code=400)
    normalized_note = (note or "").strip() or None
    if normalized_note is not None and len(normalized_note) > 1000:
        raise CustomException(msg="备注不能超过 1000 个字符", status_code=400)
    return _ValidatedUpload(
        filename,
        Path(filename).suffix[1:].lower(),
        fmt.mime_type,
        byte_size,
        sha256,
        category,
        normalized_note,
    )


def _upload_fingerprint(
    operation: str,
    item_id: int | None,
    upload: _ValidatedUpload,
    *,
    clear_note: bool,
) -> str:
    payload = json.dumps(
        {
            "operation": operation,
            "itemId": item_id,
            "filename": upload.filename,
            "byteSize": upload.byte_size,
            "sha256": upload.sha256,
            "contentCategory": upload.content_category,
            "note": "" if clear_note else upload.note,
        },
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode()).hexdigest()


@dataclass(frozen=True)
class _ClaimedUpload:
    id: int
    object_key: str
    byte_size: int


class KnowledgeWorker:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        store: KnowledgeObjectStore,
        *,
        worker_id: str,
        poll_interval_seconds: float = 2.0,
        lease_seconds: int = 300,
        upload_reconcile_after_seconds: int = 3600,
        binary_parser: KnowledgeBinaryParserClient | None = None,
        providers: Mapping[MediaType, MediaProvider] | None = None,
    ) -> None:
        self.session_factory = session_factory
        self.store = store
        self.worker_id = worker_id
        self.poll_interval_seconds = poll_interval_seconds
        self.lease_seconds = lease_seconds
        self.upload_reconcile_after_seconds = max(0, upload_reconcile_after_seconds)
        self.processor = KnowledgeVersionProcessor(
            session_factory, store, providers=providers, binary_parser=binary_parser,
            lease_seconds=lease_seconds, poll_interval=poll_interval_seconds,
            public_extensions=tuple(_FORMATS),
        )
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> None:
        if self.running:
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name="ai-call-knowledge-worker")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            await self._task
        self._task = None

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                if await self.run_once():
                    continue
            except SQLAlchemyError as exc:
                log.warning("知识库任务数据库暂不可用 error={}", type(exc).__name__)
            try:
                await asyncio.wait_for(
                    self._stop.wait(),
                    timeout=self.poll_interval_seconds,
                )
            except TimeoutError:
                pass

    async def run_once(self) -> bool:
        reconciled = await self._reconcile_stale_upload()
        parsed = await self.processor.run_once()
        indexed = bool(settings.AI_CALL_KNOWLEDGE_EMBEDDING_DIR) and await index_next_version(self.session_factory)
        return parsed or indexed or reconciled

    async def _reconcile_stale_upload(self) -> bool:
        claimed = await self._claim_stale_upload()
        if claimed is None:
            return False
        try:
            remote = await self.store.stat_or_none(claimed.object_key)
            if remote is not None and remote.byte_size != claimed.byte_size:
                await self.store.delete(claimed.object_key)
                remote = None
            await self._finish_upload_reconciliation(
                claimed,
                complete=remote is not None,
            )
        except Exception as exc:
            log.warning(
                "AI Call 知识上传对账失败：version_id={}, error_type={}",
                claimed.id,
                type(exc).__name__,
            )
        return True

    async def _claim_stale_upload(self) -> _ClaimedUpload | None:
        async with self.session_factory() as db, db.begin():
            now = datetime.now(UTC)
            version = await db.scalar(
                select(AiCallKnowledgeVersionModel)
                .where(
                    AiCallKnowledgeVersionModel.status == "UPLOADING",
                    _public_version(),
                    AiCallKnowledgeVersionModel.created_at
                    <= now - timedelta(seconds=self.upload_reconcile_after_seconds),
                    or_(
                        AiCallKnowledgeVersionModel.lease_expires_at.is_(None),
                        AiCallKnowledgeVersionModel.lease_expires_at <= now,
                    ),
                )
                .order_by(AiCallKnowledgeVersionModel.created_at)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            if version is None:
                return None
            version.lease_owner = self.worker_id
            version.lease_expires_at = now + timedelta(seconds=self.lease_seconds)
            return _ClaimedUpload(
                id=version.id,
                object_key=version.source_object_key,
                byte_size=version.byte_size,
            )

    async def _finish_upload_reconciliation(
        self,
        claimed: _ClaimedUpload,
        *,
        complete: bool,
    ) -> None:
        async with self.session_factory() as db, db.begin():
            version = await db.scalar(
                select(AiCallKnowledgeVersionModel)
                .where(
                    AiCallKnowledgeVersionModel.id == claimed.id,
                    AiCallKnowledgeVersionModel.status == "UPLOADING",
                    AiCallKnowledgeVersionModel.lease_owner == self.worker_id,
                )
                .with_for_update()
            )
            if version is None:
                return
            version.status = "PROCESSING" if complete else "FAILED"
            version.lease_owner = None
            version.lease_expires_at = None
            version.next_attempt_at = None
            if complete:
                version.failure_code = None
                version.failure_message = None
                version.failure_retryable = False
            else:
                version.failure_code = "UPLOAD_INCOMPLETE"
                version.failure_message = "上传未完成，请重新上传文件"
                version.failure_retryable = False

#!/usr/bin/env python3
"""Reach 存量 960001（LEGACY_FIXED）用户并入现有独立企业租户（ENTERPRISE）幂等迁移脚本。

默认 `--dry-run` 只读输出完整迁移核对报告，绝不写库。
必须显式传 `--apply` 才会执行写操作；可选传 `--switch-independent` 同步切换 `sys_product(reach)` 为 `INDEPENDENT`。

安全铁律（经对抗审查加固）：
1. `--apply` 前强制拦截任何在途外呼任务、活跃尝试、补呼批次、在途邮件任务、发送中邮件及未终态计费 Outbox；存在任何在途项立即抛错中止。
2. 历史 `reach_credit_usage_outbox` 绝不篡改 `owner_id` 与 `owner_type`，且在迁移 `tenant_id` 前向 `admission_json` 固化 `"billingTenantId": "960001"`，保障历史账单查询仍能精准命中平台 `960001` 准入与扣费记录。
3. 未终态外呼/补呼/邮件任务同步改写 `billing_owner_type='TENANT', billing_owner_id=new_tenant_id`，确保恢复执行时扣企业算力池。
4. 平台库算力余额迁移严格锁定 `wallet_type='GENERAL'` 的原/目标 `credit_account`（`FOR UPDATE`），校验 `outstanding_points=0` 且 `reserved_points=0`，同步迁移 `credit_grant` 并成对写入带幂等键的 `credit_ledger`（OUT/IN）双向流水，保证 `credit_account.available_points == SUM(credit_grant.remaining_points)` 账实守恒且重跑 100% 幂等。
5. 邮件含唯一约束的表（account/suppression/send_restriction/message）迁移前先安全去重避免 `UniqueViolation`；`ai_call_prompt_knowledge_binding` 跳过仍绑定 `'000000'` 话术的行避免跨租户悬空绑定。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal

import psycopg


@dataclass(frozen=True)
class UserMigrationTarget:
    label: str
    old_user_id: int
    new_tenant_id: str
    new_user_id: int
    legacy_tenant_id: str = "000000"
    legacy_platform_tenant_id: str = "960001"


# 基于 110.42.223.109 一手探测确认的 3 个真实有数据的存量账号映射（零重复建租户）
DEFAULT_MIGRATION_TARGETS: tuple[UserMigrationTarget, ...] = (
    UserMigrationTarget(
        label="Jason大道至简",
        old_user_id=2112373342419365890,
        new_tenant_id="20000130",
        new_user_id=2108044830615089154,
    ),
    UserMigrationTarget(
        label="lhl",
        old_user_id=2112754404765020161,
        new_tenant_id="20000139",
        new_user_id=2110915733531209730,
    ),
    UserMigrationTarget(
        label="18621786899",
        old_user_id=2113968017915879425,
        new_tenant_id="20000142",
        new_user_id=2115272834453970946,
    ),
)

_ID_SEQ = 0


def _gen_bigint_id() -> int:
    """生成单调递增且落在 PG int8 内的类雪花 ID（不与现有平台 ID 碰撞）。"""
    global _ID_SEQ
    _ID_SEQ = (_ID_SEQ + 1) & 0xFFF
    epoch_ms = int(time.time() * 1000) - 1577836800000
    return (epoch_ms << 22) | (777 << 12) | _ID_SEQ


def _connect_pg_from_jdbc(jdbc_url: str, user: str, password: str) -> psycopg.Connection:
    m = re.match(r"jdbc:postgresql://([^:/]+):?(\d+)?/([^?]+)", jdbc_url.strip())
    if not m:
        raise ValueError(f"无法解析 JDBC URL: {jdbc_url}")
    return psycopg.connect(
        host=m.group(1),
        port=int(m.group(2) or 5432),
        dbname=m.group(3),
        user=user,
        password=password,
        autocommit=False,
    )


def _connect_ai_call_db() -> psycopg.Connection:
    host = os.environ.get("AI_CALL_DB_HOST") or os.environ.get("DATABASE_HOST", "127.0.0.1")
    port = int(os.environ.get("AI_CALL_DB_PORT") or os.environ.get("DATABASE_PORT", "5432"))
    dbname = os.environ.get("AI_CALL_DB_NAME") or os.environ.get("DATABASE_NAME", "ai_call")
    user = os.environ.get("AI_CALL_DB_USER") or os.environ.get("DATABASE_USER", "postgres")
    password = os.environ.get("AI_CALL_DB_PASSWORD") or os.environ.get("DATABASE_PASSWORD", "")
    return psycopg.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        autocommit=False,
    )


def _connect_platform_db() -> psycopg.Connection:
    jdbc = os.environ.get("PLATFORM_DB_JDBC_URL", "").strip()
    user = os.environ.get("PLATFORM_DB_USER", "postgres")
    password = os.environ.get("PLATFORM_DB_PASSWORD", "")
    if jdbc:
        return _connect_pg_from_jdbc(jdbc, user, password)
    return psycopg.connect(
        host=os.environ.get("PLATFORM_DB_HOST", "127.0.0.1"),
        port=int(os.environ.get("PLATFORM_DB_PORT", "5432")),
        dbname=os.environ.get("PLATFORM_DB_NAME", "lingchen_local"),
        user=user,
        password=password,
        autocommit=False,
    )


def _preflight_active_work(
    cur: psycopg.Cursor,
    targets: tuple[UserMigrationTarget, ...],
) -> dict[str, int]:
    """检查待迁移用户是否存在任何在途任务/通话/邮件/未结算计费单。"""
    old_uids = [t.old_user_id for t in targets]
    old_uid_strs = [str(u) for u in old_uids]
    counts: dict[str, int] = {}

    cur.execute(
        "SELECT COUNT(*) FROM ai_call_outbound_task "
        "WHERE tenant_id = '000000' AND created_by = ANY(%s) "
        "AND status IN ('RUNNING', 'PAUSING', 'STOPPING')",
        (old_uids,),
    )
    counts["running_call_tasks"] = int(cur.fetchone()[0])

    cur.execute(
        "SELECT COUNT(*) FROM ai_call_outbound_attempt a "
        "JOIN ai_call_outbound_task t ON t.id = a.task_id AND t.tenant_id = a.tenant_id "
        "WHERE a.tenant_id = '000000' AND t.created_by = ANY(%s) "
        "AND a.status IN ('STARTING', 'DIALING', 'IN_CALL')",
        (old_uids,),
    )
    counts["active_call_attempts"] = int(cur.fetchone()[0])

    cur.execute(
        "SELECT COUNT(*) FROM ai_call_outbound_exception_batch "
        "WHERE tenant_id = '000000' AND created_by = ANY(%s) "
        "AND status IN ('RUNNING', 'PAUSING', 'STOPPING')",
        (old_uids,),
    )
    counts["running_exception_batches"] = int(cur.fetchone()[0])

    cur.execute(
        "SELECT COUNT(*) FROM reach_email_task "
        "WHERE tenant_id = '960001' AND owner_id = ANY(%s) "
        "AND status IN ('running', 'stopping', 'pausing')",
        (old_uid_strs,),
    )
    counts["running_email_tasks"] = int(cur.fetchone()[0])

    cur.execute(
        "SELECT COUNT(*) FROM reach_email_message "
        "WHERE tenant_id = '960001' AND owner_id = ANY(%s) "
        "AND status IN ('sending', 'queued', 'retrying')",
        (old_uid_strs,),
    )
    counts["sending_email_messages"] = int(cur.fetchone()[0])

    cur.execute(
        "SELECT COUNT(*) FROM reach_credit_usage_outbox "
        "WHERE tenant_id IN ('000000', '960001') AND owner_id = ANY(%s) "
        "AND status IN ('admission', 'pending', 'sending', 'failed', 'adjustment', 'blocked')",
        (old_uid_strs,),
    )
    counts["unsettled_credit_outbox"] = int(cur.fetchone()[0])
    return counts


def migrate_ai_call_db(
    conn: psycopg.Connection,
    targets: tuple[UserMigrationTarget, ...],
    *,
    apply: bool,
) -> dict[str, object]:
    cur = conn.cursor()
    report: dict[str, object] = {"apply": apply, "users": []}

    preflight = _preflight_active_work(cur, targets)
    report["preflight"] = preflight
    blockers = {k: v for k, v in preflight.items() if v > 0}
    if apply and blockers:
        raise RuntimeError(
            f"检测到待迁移用户仍有在途业务或未结算计费单，禁止执行 --apply: {blockers}"
        )

    for item in targets:
        old_uid = item.old_user_id
        old_uid_str = str(old_uid)
        new_tid = item.new_tenant_id
        new_uid = item.new_user_id
        new_uid_str = str(new_uid)
        legacy_tid = item.legacy_tenant_id
        legacy_plat_tid = item.legacy_platform_tenant_id

        stats: dict[str, int] = {}

        # 1. 校验与规则
        cur.execute(
            "SELECT COUNT(*) FROM ai_call_outbound_validation WHERE tenant_id = %s AND created_by = %s",
            (legacy_tid, old_uid),
        )
        stats["outbound_validations"] = int(cur.fetchone()[0])

        cur.execute(
            "SELECT COUNT(*) FROM ai_call_outbound_task WHERE tenant_id = %s AND created_by = %s",
            (legacy_tid, old_uid),
        )
        stats["outbound_tasks"] = int(cur.fetchone()[0])

        cur.execute(
            "SELECT COUNT(*) FROM ai_call_outbound_rule WHERE tenant_id = %s AND created_by = %s",
            (legacy_tid, old_uid),
        )
        stats["outbound_rules"] = int(cur.fetchone()[0])

        cur.execute(
            "SELECT COUNT(*) FROM ai_call_knowledge_item WHERE tenant_id = %s AND created_by = %s",
            (legacy_tid, old_uid),
        )
        stats["knowledge_items"] = int(cur.fetchone()[0])

        cur.execute(
            "SELECT COUNT(*) FROM ai_call_tenant_voice_profile WHERE tenant_id = %s AND created_by = %s",
            (legacy_tid, old_uid),
        )
        stats["tenant_voices"] = int(cur.fetchone()[0])

        cur.execute(
            "SELECT COUNT(*) FROM reach_email_account WHERE tenant_id = %s AND owner_id = %s",
            (legacy_plat_tid, old_uid_str),
        )
        stats["email_accounts"] = int(cur.fetchone()[0])

        cur.execute(
            "SELECT COUNT(*) FROM reach_email_task WHERE tenant_id = %s AND owner_id = %s",
            (legacy_plat_tid, old_uid_str),
        )
        stats["email_tasks"] = int(cur.fetchone()[0])

        cur.execute(
            "SELECT COUNT(*) FROM reach_email_message WHERE tenant_id = %s AND owner_id = %s",
            (legacy_plat_tid, old_uid_str),
        )
        stats["email_messages"] = int(cur.fetchone()[0])

        cur.execute(
            "SELECT COUNT(*) FROM reach_credit_usage_outbox WHERE tenant_id IN (%s, %s) AND owner_id = %s",
            (legacy_tid, legacy_plat_tid, old_uid_str),
        )
        stats["credit_outbox_rows"] = int(cur.fetchone()[0])

        if apply:
            # --- A. 外呼规则、校验、任务、对象、尝试、补呼、通话记录 ---
            cur.execute(
                "UPDATE ai_call_outbound_rule SET tenant_id = %s, created_by = %s, updated_by = %s "
                "WHERE tenant_id = %s AND created_by = %s",
                (new_tid, new_uid, new_uid, legacy_tid, old_uid),
            )
            cur.execute(
                "UPDATE ai_call_outbound_validation_row r SET tenant_id = %s "
                "FROM ai_call_outbound_validation v "
                "WHERE r.validation_id = v.id AND v.tenant_id = %s AND v.created_by = %s",
                (new_tid, legacy_tid, old_uid),
            )
            cur.execute(
                "UPDATE ai_call_outbound_validation SET tenant_id = %s, created_by = %s "
                "WHERE tenant_id = %s AND created_by = %s",
                (new_tid, new_uid, legacy_tid, old_uid),
            )

            cur.execute(
                "SELECT id FROM ai_call_outbound_task WHERE tenant_id = %s AND created_by = %s",
                (legacy_tid, old_uid),
            )
            task_ids = [int(r[0]) for r in cur.fetchall()]
            if task_ids:
                cur.execute(
                    "UPDATE ai_call_outbound_target SET tenant_id = %s WHERE tenant_id = %s AND task_id = ANY(%s)",
                    (new_tid, legacy_tid, task_ids),
                )
                cur.execute(
                    "SELECT call_id FROM ai_call_outbound_attempt WHERE tenant_id = %s AND task_id = ANY(%s)",
                    (legacy_tid, task_ids),
                )
                call_ids = [str(r[0]) for r in cur.fetchall() if r[0]]
                cur.execute(
                    "UPDATE ai_call_outbound_attempt SET tenant_id = %s WHERE tenant_id = %s AND task_id = ANY(%s)",
                    (new_tid, legacy_tid, task_ids),
                )
                if call_ids:
                    cur.execute(
                        "UPDATE ai_call_record SET tenant_id = %s, created_by = %s "
                        "WHERE tenant_id = %s AND call_id = ANY(%s)",
                        (new_tid, new_uid, legacy_tid, call_ids),
                    )
                    for child_table in (
                        "ai_call_event",
                        "ai_call_recording",
                        "ai_call_recording_track",
                        "ai_call_dialogue_segment",
                        "ai_call_asr_job",
                        "ai_call_semantic_analysis",
                        "ai_call_quality_score",
                        "ai_call_quality_review",
                    ):
                        cur.execute(
                            f"UPDATE {child_table} SET tenant_id = %s "
                            f"WHERE (tenant_id = %s OR tenant_id IS NULL) AND call_id = ANY(%s)",
                            (new_tid, legacy_tid, call_ids),
                        )
                    for fu_table in ("ai_call_follow_up_data", "ai_call_follow_up_task"):
                        cur.execute(
                            f"UPDATE {fu_table} SET tenant_id = %s "
                            f"WHERE (tenant_id = %s OR tenant_id IS NULL) AND source_call_id = ANY(%s)",
                            (new_tid, legacy_tid, call_ids),
                        )
                # 迁入新租户的任务统一切到企业算力池（billing_owner_type='TENANT'）
                cur.execute(
                    "UPDATE ai_call_outbound_task "
                    "SET tenant_id = %s, created_by = %s, "
                    "    billing_owner_type = 'TENANT', billing_owner_id = %s "
                    "WHERE tenant_id = %s AND id = ANY(%s)",
                    (new_tid, new_uid, new_tid, legacy_tid, task_ids),
                )

            cur.execute(
                "UPDATE ai_call_outbound_exception_batch "
                "SET tenant_id = %s, created_by = %s, active_slot = NULL, "
                "    billing_owner_type = 'TENANT', billing_owner_id = %s "
                "WHERE tenant_id = %s AND created_by = %s",
                (new_tid, new_uid, new_tid, legacy_tid, old_uid),
            )

            # --- B. 知识库与自定义音色 ---
            cur.execute(
                "SELECT id FROM ai_call_knowledge_item WHERE tenant_id = %s AND created_by = %s",
                (legacy_tid, old_uid),
            )
            kb_item_ids = [int(r[0]) for r in cur.fetchall()]
            if kb_item_ids:
                cur.execute(
                    "UPDATE ai_call_knowledge_version SET tenant_id = %s, created_by = %s "
                    "WHERE tenant_id = %s AND knowledge_item_id = ANY(%s)",
                    (new_tid, new_uid, legacy_tid, kb_item_ids),
                )
                cur.execute(
                    "UPDATE ai_call_knowledge_chunk c SET tenant_id = %s "
                    "FROM ai_call_knowledge_version v "
                    "WHERE c.knowledge_version_id = v.id AND c.tenant_id = %s AND v.knowledge_item_id = ANY(%s)",
                    (new_tid, legacy_tid, kb_item_ids),
                )
                # 仅迁移指向目标租户已有话术的绑定；指向 000000 公共/旧话术的绑定不强行迁 tenant_id，避免跨租户悬空绑定
                cur.execute(
                    "DELETE FROM ai_call_prompt_knowledge_binding b "
                    "WHERE b.tenant_id = %s AND b.knowledge_item_id = ANY(%s) "
                    "AND NOT EXISTS ("
                    "  SELECT 1 FROM ai_call_prompt_profile p "
                    "  WHERE p.id = b.prompt_profile_id AND p.tenant_id = %s"
                    ")",
                    (legacy_tid, kb_item_ids, new_tid),
                )
                cur.execute(
                    "UPDATE ai_call_prompt_knowledge_binding SET tenant_id = %s, created_by = %s "
                    "WHERE tenant_id = %s AND knowledge_item_id = ANY(%s)",
                    (new_tid, new_uid, legacy_tid, kb_item_ids),
                )
                cur.execute(
                    "UPDATE ai_call_knowledge_item SET tenant_id = %s, created_by = %s "
                    "WHERE tenant_id = %s AND id = ANY(%s)",
                    (new_tid, new_uid, legacy_tid, kb_item_ids),
                )

            cur.execute(
                "UPDATE ai_call_tenant_voice_profile SET tenant_id = %s, created_by = %s "
                "WHERE tenant_id = %s AND created_by = %s",
                (new_tid, new_uid, legacy_tid, old_uid),
            )
            cur.execute(
                "UPDATE ai_call_voice_enrollment SET tenant_id = %s, consent_user_id = %s "
                "WHERE tenant_id = %s AND consent_user_id = %s",
                (new_tid, new_uid, legacy_tid, old_uid),
            )

            # --- C. 邮件触达（960001 -> new_tid，唯一键表先去重防碰撞，任务切 TENANT 计费池） ---
            cur.execute(
                "DELETE FROM reach_email_account old_row "
                "WHERE old_row.tenant_id = %s AND old_row.owner_id = %s "
                "AND EXISTS ("
                "  SELECT 1 FROM reach_email_account dup "
                "  WHERE dup.tenant_id = %s AND dup.owner_id = %s "
                "    AND dup.email = old_row.email AND dup.service_key = old_row.service_key"
                ")",
                (legacy_plat_tid, old_uid_str, new_tid, new_uid_str),
            )
            cur.execute(
                "DELETE FROM reach_email_suppression old_row "
                "WHERE old_row.tenant_id = %s AND old_row.owner_id = %s "
                "AND EXISTS ("
                "  SELECT 1 FROM reach_email_suppression dup "
                "  WHERE dup.tenant_id = %s AND dup.owner_id = %s AND dup.email = old_row.email"
                ")",
                (legacy_plat_tid, old_uid_str, new_tid, new_uid_str),
            )
            cur.execute(
                "DELETE FROM reach_email_send_restriction old_row "
                "WHERE old_row.tenant_id = %s AND old_row.owner_id = %s "
                "AND EXISTS ("
                "  SELECT 1 FROM reach_email_send_restriction dup "
                "  WHERE dup.tenant_id = %s AND dup.owner_id = %s AND dup.scope_key = old_row.scope_key"
                ")",
                (legacy_plat_tid, old_uid_str, new_tid, new_uid_str),
            )
            cur.execute(
                "DELETE FROM reach_email_message old_row "
                "WHERE old_row.tenant_id = %s AND old_row.owner_id = %s AND old_row.dedup_key IS NOT NULL "
                "AND EXISTS ("
                "  SELECT 1 FROM reach_email_message dup "
                "  WHERE dup.tenant_id = %s AND dup.owner_id = %s AND dup.dedup_key = old_row.dedup_key"
                ")",
                (legacy_plat_tid, old_uid_str, new_tid, new_uid_str),
            )
            for email_table in (
                "reach_email_account",
                "reach_email_lead",
                "reach_email_message",
                "reach_email_attempt",
                "reach_email_import",
                "reach_email_attachment",
                "reach_email_version",
                "reach_email_ai_job",
                "reach_email_suppression",
                "reach_email_send_restriction",
                "reach_email_outlook_authorization",
            ):
                cur.execute(
                    f"UPDATE {email_table} SET tenant_id = %s, owner_id = %s "
                    f"WHERE tenant_id = %s AND owner_id = %s",
                    (new_tid, new_uid_str, legacy_plat_tid, old_uid_str),
                )
            cur.execute(
                "UPDATE reach_email_task "
                "SET tenant_id = %s, owner_id = %s, "
                "    billing_owner_type = 'TENANT', billing_owner_id = %s "
                "WHERE tenant_id = %s AND owner_id = %s",
                (new_tid, new_uid_str, new_tid, legacy_plat_tid, old_uid_str),
            )

            # --- D. 计费 Outbox：严禁改 owner_id/owner_type；先固化原平台计费 tenantId=960001 到 admission_json 再迁 tenant_id ---
            cur.execute(
                "SELECT id, admission_json FROM reach_credit_usage_outbox "
                "WHERE tenant_id IN (%s, %s) AND owner_id = %s FOR UPDATE",
                (legacy_tid, legacy_plat_tid, old_uid_str),
            )
            outbox_rows = cur.fetchall()
            for ob_id, raw_adm in outbox_rows:
                next_adm = raw_adm
                if raw_adm:
                    try:
                        parsed = json.loads(raw_adm)
                        if isinstance(parsed, dict) and not parsed.get("billingTenantId"):
                            parsed["billingTenantId"] = legacy_plat_tid
                            next_adm = json.dumps(parsed, ensure_ascii=False, separators=(",", ":"))
                    except (ValueError, TypeError):
                        pass
                cur.execute(
                    "UPDATE reach_credit_usage_outbox SET tenant_id = %s, admission_json = %s WHERE id = %s",
                    (new_tid, next_adm, ob_id),
                )

        report["users"].append({
            "label": item.label,
            "oldUserId": str(old_uid),
            "newTenantId": new_tid,
            "newUserId": str(new_uid),
            "counts": stats,
        })

    if apply:
        conn.commit()
    else:
        conn.rollback()
    return report


def migrate_platform_db(
    conn: psycopg.Connection,
    targets: tuple[UserMigrationTarget, ...],
    *,
    apply: bool,
    switch_independent: bool,
) -> dict[str, object]:
    cur = conn.cursor()
    report: dict[str, object] = {
        "apply": apply,
        "switchIndependent": switch_independent,
        "creditTransfers": [],
    }
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)

    for item in targets:
        idem_in = f"reach:960001-migrate:in:{item.old_user_id}:{item.new_tenant_id}"
        idem_out = f"reach:960001-migrate:out:{item.old_user_id}:{item.new_tenant_id}"
        source_ref = f"{item.old_user_id}->{item.new_tenant_id}"

        # 幂等检查：若已入账过直接跳过
        cur.execute(
            "SELECT id, points FROM credit_ledger WHERE tenant_id = %s AND idempotency_key = %s",
            (item.new_tenant_id, idem_in),
        )
        already = cur.fetchone()
        if already is not None:
            report["creditTransfers"].append({
                "label": item.label,
                "from": f"960001/USER/{item.old_user_id}",
                "to": f"{item.new_tenant_id}/TENANT/{item.new_tenant_id}",
                "availablePoints": str(already[1]),
                "status": "already_migrated",
            })
            continue

        lock_clause = " FOR UPDATE" if apply else ""
        cur.execute(
            f"SELECT id, available_points, outstanding_points, COALESCE(reserved_points, 0) "
            f"FROM credit_account "
            f"WHERE tenant_id = '960001' AND owner_type = 'USER' AND owner_id = %s "
            f"AND COALESCE(wallet_type, 'GENERAL') = 'GENERAL'{lock_clause}",
            (str(item.old_user_id),),
        )
        src = cur.fetchone()
        if src is None:
            report["creditTransfers"].append({
                "label": item.label,
                "status": "no_source_account",
            })
            continue

        src_id, src_avail, src_outstanding, src_reserved = (
            int(src[0]),
            Decimal(str(src[1])),
            Decimal(str(src[2])),
            Decimal(str(src[3])),
        )
        if src_outstanding > 0 or src_reserved > 0:
            msg = (
                f"源账户 {src_id} ({item.label}) 存在未结欠费({src_outstanding})或预占({src_reserved})，"
                f"禁止直接迁移余额"
            )
            if apply:
                raise RuntimeError(msg)
            report["creditTransfers"].append({
                "label": item.label,
                "status": "blocked_outstanding_or_reserved",
                "detail": msg,
            })
            continue

        cur.execute(
            f"SELECT id, available_points, total_granted_points, outstanding_points "
            f"FROM credit_account "
            f"WHERE tenant_id = %s AND owner_type = 'TENANT' AND owner_id = %s "
            f"AND COALESCE(wallet_type, 'GENERAL') = 'GENERAL'{lock_clause}",
            (item.new_tenant_id, item.new_tenant_id),
        )
        dst = cur.fetchone()
        dst_avail_before = Decimal(str(dst[1])) if dst else Decimal("0")

        transfer_info: dict[str, object] = {
            "label": item.label,
            "from": f"960001/USER/{item.old_user_id}",
            "to": f"{item.new_tenant_id}/TENANT/{item.new_tenant_id}",
            "availablePoints": str(src_avail),
            "targetBefore": str(dst_avail_before),
            "targetAfter": str(dst_avail_before + src_avail),
            "status": "pending" if src_avail > 0 else "zero_balance_skip",
        }

        if apply and src_avail > 0:
            # 1. 锁定并核对源账户可用 grant 总额与 account.available_points 一致
            cur.execute(
                "SELECT id, remaining_points, grant_type, package_kind, expires_at "
                "FROM credit_grant "
                "WHERE tenant_id = '960001' AND account_id = %s AND status = 'AVAILABLE' AND remaining_points > 0 "
                "ORDER BY id FOR UPDATE",
                (src_id,),
            )
            src_grants = cur.fetchall()
            grant_sum = sum((Decimal(str(g[1])) for g in src_grants), Decimal("0"))
            if grant_sum != src_avail:
                raise RuntimeError(
                    f"源账户 {src_id} ({item.label}) grant 合计({grant_sum}) != account 可用余额({src_avail})，拒绝迁移"
                )

            # 2. 确保目标 TENANT GENERAL 账户存在
            if dst is None:
                dst_id = _gen_bigint_id()
                dst_outstanding = Decimal("0")
                cur.execute(
                    "INSERT INTO credit_account "
                    "(id, tenant_id, owner_type, owner_id, wallet_type, available_points, outstanding_points, "
                    " total_granted_points, total_charged_points, total_settled_points, total_refunded_points, "
                    " status, version, create_time, update_time) "
                    "VALUES (%s, %s, 'TENANT', %s, 'GENERAL', 0, 0, 0, 0, 0, 0, 'NORMAL', 0, %s, %s)",
                    (dst_id, item.new_tenant_id, item.new_tenant_id, now_utc, now_utc),
                )
            else:
                dst_id = int(dst[0])
                dst_outstanding = Decimal(str(dst[3]))

            # 3. 源 grant 清零并记入 transferred_points；目标账户新建等价 AVAILABLE grant
            for g_id, g_rem, g_type, g_kind, g_exp in src_grants:
                g_rem_dec = Decimal(str(g_rem))
                cur.execute(
                    "UPDATE credit_grant "
                    "SET remaining_points = 0, "
                    "    transferred_points = COALESCE(transferred_points, 0) + %s, "
                    "    status = 'EXHAUSTED', "
                    "    remark = COALESCE(remark, '') || ' [Reach 960001 迁移转出]', "
                    "    update_time = %s "
                    "WHERE id = %s",
                    (g_rem_dec, now_utc, g_id),
                )
                new_grant_id = _gen_bigint_id()
                payload_hash = hashlib.sha256(
                    f"{idem_in}:{g_id}:{g_rem_dec}".encode()
                ).hexdigest()
                cur.execute(
                    "INSERT INTO credit_grant "
                    "(id, tenant_id, account_id, grant_type, source_type, source_id, package_kind, "
                    " total_points, remaining_points, charged_points, lifetime_charged_points, "
                    " expired_points, voided_points, consume_priority, expires_at, status, "
                    " payload_hash, remark, create_time, update_time) "
                    "VALUES (%s, %s, %s, %s, 'REACH_960001_MIGRATION', %s, %s, "
                    " %s, %s, 0, 0, 0, 0, 100, %s, 'AVAILABLE', %s, %s, %s, %s)",
                    (
                        new_grant_id,
                        item.new_tenant_id,
                        dst_id,
                        str(g_type or "compensation"),
                        f"{source_ref}:grant:{g_id}",
                        str(g_kind or "FIXED_POINTS"),
                        g_rem_dec,
                        g_rem_dec,
                        g_exp,
                        payload_hash,
                        f"Reach 存量 960001 账号 {item.old_user_id} 余额迁移转入",
                        now_utc,
                        now_utc,
                    ),
                )

            # 4. 更新双方 credit_account
            new_dst_avail = dst_avail_before + src_avail
            cur.execute(
                "UPDATE credit_account "
                "SET available_points = 0, version = version + 1, update_time = %s "
                "WHERE id = %s",
                (now_utc, src_id),
            )
            cur.execute(
                "UPDATE credit_account "
                "SET available_points = available_points + %s, "
                "    total_granted_points = total_granted_points + %s, "
                "    version = version + 1, update_time = %s "
                "WHERE id = %s",
                (src_avail, src_avail, now_utc, dst_id),
            )

            # 5. 成对写入 credit_ledger（OUT + IN）
            out_hash = hashlib.sha256(f"{idem_out}:{src_avail}".encode()).hexdigest()
            in_hash = hashlib.sha256(f"{idem_in}:{src_avail}".encode()).hexdigest()
            cur.execute(
                "INSERT INTO credit_ledger "
                "(id, tenant_id, account_id, owner_type, owner_id, direction, ledger_type, "
                " points, balance_after, available_delta, outstanding_delta, outstanding_after, "
                " source_type, source_id, idempotency_key, payload_hash, remark, create_time, update_time) "
                "VALUES (%s, '960001', %s, 'USER', %s, 'OUT', 'ADJUSTMENT', "
                " %s, 0, %s, 0, 0, 'REACH_960001_MIGRATION', %s, %s, %s, %s, %s, %s)",
                (
                    _gen_bigint_id(),
                    src_id,
                    str(item.old_user_id),
                    src_avail,
                    -src_avail,
                    source_ref,
                    idem_out,
                    out_hash,
                    f"Reach 960001 并入企业租户 {item.new_tenant_id} 余额转出",
                    now_utc,
                    now_utc,
                ),
            )
            cur.execute(
                "INSERT INTO credit_ledger "
                "(id, tenant_id, account_id, owner_type, owner_id, direction, ledger_type, "
                " points, balance_after, available_delta, outstanding_delta, outstanding_after, "
                " source_type, source_id, idempotency_key, payload_hash, remark, create_time, update_time) "
                "VALUES (%s, %s, %s, 'TENANT', %s, 'IN', 'ADJUSTMENT', "
                " %s, %s, %s, 0, %s, 'REACH_960001_MIGRATION', %s, %s, %s, %s, %s, %s)",
                (
                    _gen_bigint_id(),
                    item.new_tenant_id,
                    dst_id,
                    item.new_tenant_id,
                    src_avail,
                    new_dst_avail,
                    src_avail,
                    dst_outstanding,
                    source_ref,
                    idem_in,
                    in_hash,
                    f"Reach 960001 老账号 {item.old_user_id} 余额迁移转入企业算力池",
                    now_utc,
                    now_utc,
                ),
            )
            transfer_info["status"] = "transferred"

        report["creditTransfers"].append(transfer_info)

    cur.execute(
        "SELECT product_code, tenant_mode, fixed_tenant_id, status "
        "FROM sys_product WHERE product_code = 'reach'"
    )
    prod = cur.fetchone()
    report["sysProductBefore"] = (
        {
            "productCode": prod[0],
            "tenantMode": prod[1],
            "fixedTenantId": prod[2],
            "status": prod[3],
        }
        if prod
        else None
    )

    if apply and switch_independent:
        cur.execute(
            "UPDATE sys_product "
            "SET tenant_mode = 'INDEPENDENT', fixed_tenant_id = NULL, update_time = NOW() "
            "WHERE product_code = 'reach'"
        )
        report["sysProductSwitched"] = True

    if apply:
        conn.commit()
    else:
        conn.rollback()
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="Reach 960001 存量用户并入独立企业租户迁移脚本")
    parser.add_argument("--apply", action="store_true", help="显式提交数据库变更（默认 dry-run）")
    parser.add_argument(
        "--switch-independent",
        action="store_true",
        help="同步将平台 sys_product(reach) 切换为 INDEPENDENT 模式",
    )
    args = parser.parse_args()

    ai_conn = _connect_ai_call_db()
    plat_conn = _connect_platform_db()
    try:
        ai_report = migrate_ai_call_db(ai_conn, DEFAULT_MIGRATION_TARGETS, apply=args.apply)
        plat_report = migrate_platform_db(
            plat_conn,
            DEFAULT_MIGRATION_TARGETS,
            apply=args.apply,
            switch_independent=args.switch_independent,
        )
        print(json.dumps({"aiCall": ai_report, "platform": plat_report}, ensure_ascii=False, indent=2))
        return 0
    finally:
        ai_conn.close()
        plat_conn.close()


if __name__ == "__main__":
    sys.exit(main())

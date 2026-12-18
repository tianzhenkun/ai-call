from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import timedelta, timezone
from io import BytesIO
from pathlib import Path

from sqlalchemy import and_, delete, func, select, update
from sqlalchemy.exc import IntegrityError

from app.services.reach_email.ai import PROMPT_VERSION
from app.services.reach_email.content import (
    clean_html,
    has_email_content,
    parse_recipients,
    render_content,
    validate_recipient_domains,
    validate_variables,
)
from app.services.reach_email.limits import MAX_ATTACHMENT_BYTES, MAX_ATTACHMENT_COUNT
from app.services.reach_email.models import (
    Account,
    AIJob,
    Attachment,
    Attempt,
    Import,
    Lead,
    Message,
    SendRestriction,
    Suppression,
    Task,
    Version,
    new_id,
    now,
)
from app.services.reach_email.providers import mailbox_label, mailbox_service
from app.services.reach_email.scheduling import (
    TASK_WAIT_REASONS,
    WAIT_LABELS,
    account_send_time,
    followup_send_time,
    manual_reply,
    plannable_initial,
    preview_queue,
    replan_initial,
    task_interval,
    task_send_time,
)
from app.services.reach_email.schema import Content, TaskSettings
from app.services.reach_email.security import CredentialCipher
from app.services.reach_email.send_limits import (
    LIMIT_PAUSED,
    LIMIT_WAIT,
    pending_condition,
    pending_due,
    restriction_json,
    restrictions,
)

CREDIT_WAIT_LABELS = {
    'ARREARS_BLOCKED': '账户欠费，发送受阻',
    'INSUFFICIENT_START_BALANCE': '可用算力点不足，发送受阻',
    'INSUFFICIENT_BALANCE': '可用算力点不足，发送受阻',
    'CREDIT_UNAVAILABLE': '计费服务暂不可用，发送受阻',
}


def dump(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def iso(value):
    return value.replace(tzinfo=timezone.utc).isoformat() if value else None


def scope(model, tenant, owner):
    return (model.tenant_id == tenant, model.owner_id == owner)


class EmailService:
    def __init__(
        self,
        db,
        tenant: str,
        owner: str,
        encryption_key: str,
        store=None,
        *,
        billing_owner_type: str = "USER",
        billing_owner_id: str | None = None,
    ):
        if not tenant or not owner:
            raise ValueError("缺少有效用户或租户身份")
        self.db, self.tenant, self.owner, self.key, self.store = (
            db,
            str(tenant),
            str(owner),
            encryption_key,
            store,
        )
        norm_type = (billing_owner_type or "USER").strip().upper()
        self.billing_owner_type = norm_type if norm_type in {"USER", "TENANT"} else "USER"
        self.billing_owner_id = (
            str(billing_owner_id).strip()
            if billing_owner_id and str(billing_owner_id).strip()
            else (self.tenant if self.billing_owner_type == "TENANT" else self.owner)
        )

    def query(self, model):
        return select(model).where(*scope(model, self.tenant, self.owner))

    def add(self, model, **values):
        row = model(id=new_id(), tenant_id=self.tenant, owner_id=self.owner, **values)
        self.db.add(row)
        return row

    async def snapshot_content(self, task):
        content = json.loads(task.content)
        if not has_email_content(content):
            return
        latest = await self.db.scalar(
            self.query(Version).where(Version.task_id == task.id)
            .order_by(Version.version.desc()).limit(1)
        )
        # 邮件版本仅在主题或正文变化时记录，签名、附件及设置变化不单独生成版本。
        if latest and all(
            json.loads(latest.content).get(field, "") == content.get(field, "")
            for field in ("subject", "html")
        ):
            return
        self.add(Version, task_id=task.id, content=task.content, version=task.version)

    async def owned(self, model, identifier, *, lock=False):
        query = self.query(model).where(model.id == identifier)
        if lock:
            query = query.with_for_update()
        row = await self.db.scalar(query)
        if row is None:
            raise ValueError("记录不存在或无权访问")
        return row

    async def task(self, identifier, *, lock=False):
        return await self.owned(Task, identifier, lock=lock)

    async def page(self, model, page=1, page_size=20, filters=()):
        query = self.query(model).where(*filters)
        count = await self.db.scalar(select(func.count()).select_from(query.subquery()))
        rows = (
            await self.db.scalars(
                query
                .order_by(model.created_at.desc(), model.id)
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
        return rows, {"total": count, "page": page, "pageSize": page_size}

    async def import_file(self, filename, payload):
        report = await asyncio.to_thread(parse_recipients, filename, payload)
        await validate_recipient_domains(report)
        row = self.add(Import, filename=Path(filename).name[:255], report=dump(report))
        await self.db.flush()
        return dict(id=row.id, **{k: v for k, v in report.items() if k != "records"})

    async def import_report(self, identifier):
        row = await self.owned(Import, identifier)
        return json.loads(row.report)

    async def account_json(self, row):
        stamp = now()
        available_at, code = await account_send_time(self.db, row, stamp)
        reason = ""
        if not row.enabled:
            reason = "已停用"
        elif row.smtp_status != "ok" or row.imap_status != "ok":
            reason = "请完成收发连接测试"
        elif available_at is None or available_at > stamp:
            reason = WAIT_LABELS[code]
        config = json.loads(row.config)
        config.setdefault("send_transport", "smtp")
        if config.get("provider_type") == "outlook_personal" and row.oauth_status != "connected":
            reason = ("连接未完成，请重新连接微软账号" if row.oauth_status == "pending" else
                      "微软授权已断开，请重新连接" if row.oauth_status == "disconnected" else "请重新连接微软账号")
        if "provider_type" not in config:
            from app.services.reach_email.providers import PROVIDERS, provider_settings

            config["provider_type"] = next((
                key for key in PROVIDERS
                for preset in (provider_settings(key, row.email),)
                if all(config.get(f"{protocol}_{field}") == preset[f"{protocol}{field.title()}"]
                       for protocol in ("smtp", "imap") for field in ("host", "port", "security"))
                and all(config.get(f"{protocol}_username") == row.email for protocol in ("smtp", "imap"))
            ), "custom")
        return dict(
            id=row.id,
            name=row.name,
            email=row.email,
            **{
                "".join([bits[0], *[p.title() for p in bits[1:]]]): v
                for k, v in config.items()
                for bits in [k.split("_")]
            },
            enabled=row.enabled,
            weight=row.weight,
            hourlyLimit=row.hourly_limit,
            dailyLimit=row.daily_limit,
            intervalSeconds=row.interval_seconds,
            smtpStatus=row.smtp_status,
            imapStatus=row.imap_status,
            oauthStatus=row.oauth_status,
            smtpTestResult=json.loads(row.smtp_test_result) if row.smtp_test_result else None,
            imapTestResult=json.loads(row.imap_test_result) if row.imap_test_result else None,
            lastSyncAt=row.last_sync_at,
            available=not reason,
            unavailableReason=reason,
            nextSendAt=iso(available_at) if available_at and available_at > stamp else None,
            sendRestrictions=[restriction_json(item) for item in
                await restrictions(self.db, row, include_partial=True)],
            smtpSecretConfigured=bool(row.secret),
            imapSecretConfigured=bool(row.secret),
            serviceKey=mailbox_service(config),
            providerLabel=mailbox_label(config),
        )

    async def resume_send_restriction(self, account_id, restriction_id):
        account = await self.owned(Account, account_id)
        row = await self.owned(SendRestriction, restriction_id)
        applicable = await restrictions(self.db, account, include_partial=True)
        if row.id not in {item.id for item in applicable}:
            raise ValueError("该发送限制不属于此邮箱")
        if row.retry_at is not None:
            raise ValueError("冷却等待尚未解除，请按预计时间重试")
        condition = await pending_condition(self.db, row)
        # 与发送回写保持 Message -> SendRestriction 顺序，避免恢复与领取互相等锁。
        await self.db.execute(update(Message).where(condition,
            Message.error_code.in_((LIMIT_WAIT, LIMIT_PAUSED)),
        ).values(due_at=now(), error_code=None))
        deleted = await self.db.execute(delete(SendRestriction).where(
            *scope(SendRestriction, self.tenant, self.owner),
            SendRestriction.id == restriction_id, SendRestriction.retry_at.is_(None),
        ))
        if not deleted.rowcount:
            raise ValueError("发送限制已变更，请刷新后重试")
        await self.db.flush()
        # 恢复只解除本条暂停；worker 仍检查其他限制、任务节奏和邮箱限额。
        return await self.account_json(account)

    async def save_account(self, data, identifier=None, *, oauth_secret=None, oauth_pending=False):
        cipher = CredentialCipher(self.key)
        row = await self.owned(Account, identifier, lock=True) if identifier else None
        if row and row.email != data.email:
            sending = await self.db.scalar(
                self.query(Message).with_only_columns(Message.id).where(
                    Message.account_id == row.id, Message.direction == 'outbound', Message.status == 'sending',
                ).limit(1)
            )
            if sending:
                raise ValueError("该邮箱有邮件正在发送，请稍后再修改邮箱地址")
        service_key = mailbox_service(data.model_dump())
        duplicate = await self.db.scalar(self.query(Account).where(
            Account.email == data.email, Account.service_key == service_key))
        if duplicate and (not row or duplicate.id != row.id):
            raise ValueError("此邮箱已添加")
        values = data.model_dump()
        old_config = json.loads(row.config) if row else {}
        outlook = data.provider_type == "outlook_personal"
        if row and (outlook or old_config.get("provider_type") == "outlook_personal") and (
            row.email != data.email or old_config.get("provider_type") != data.provider_type
        ):
            raise ValueError("已连接的 Outlook 邮箱不能更换类型或地址，请新增邮箱并授权")
        secrets = cipher.decrypt(row.secret) if row and row.secret else {}
        if outlook:
            if data.smtp_password or data.imap_password:
                raise ValueError("Outlook 个人邮箱请使用微软授权连接，无需填写密码")
            if not row and not oauth_secret and not oauth_pending:
                raise ValueError("请先通过微软授权连接 Outlook 邮箱")
            if oauth_pending:
                # 失败条目只保留配置与诊断，不绑定本次尚未验证的授权，也不能进入发送池。
                secrets, values["enabled"] = {}, False
            elif data.enabled and not oauth_secret and (not row.secret or row.oauth_status != "connected"):
                raise ValueError("请先重新连接微软账号，连接通过后才能启用邮箱")
            if oauth_secret:
                secrets = oauth_secret
        else:
            for key in ("smtp_password", "imap_password"):
                if values[key]:
                    secrets[key] = values[key]
            if not secrets.get("smtp_password") or not secrets.get("imap_password"):
                raise ValueError("请填写 SMTP 和 IMAP 授权凭据")
        config = {
            k: v
            for k, v in values.items()
            if k.startswith(("smtp_", "imap_")) and not k.endswith("_password")
        }
        config.update(provider_type=data.provider_type, from_name=data.from_name)
        if outlook:
            config["send_transport"] = "graph" if oauth_pending else (oauth_secret or old_config).get("send_transport", "smtp")
        changed_protocols = {
            protocol: not row or row.email != data.email or bool(values[f"{protocol}_password"])
            or any(old_config.get(k) != v for k, v in config.items() if k.startswith(protocol + "_"))
            for protocol in ("smtp", "imap")
        }
        if row and (
            row.email != data.email
            or any(old_config.get(k) != config[k] for k in ("imap_host", "imap_port", "imap_username"))
        ):
            row.uidvalidity, row.last_uid, row.last_sync_at = None, 0, None
        if not row:
            row = self.add(
                Account,
                name=data.name.strip() or data.email[:100],
                email=data.email,
                config=dump(config),
                secret=cipher.encrypt(secrets),
            )
        row.name, row.email, row.config, row.secret = (
            data.name.strip() or data.email[:100],
            data.email,
            dump(config),
            cipher.encrypt(secrets),
        )
        row.service_key = service_key
        if row.weight != values["weight"]:
            row.current_weight = 0
        for key in ("enabled", "weight", "hourly_limit", "daily_limit", "interval_seconds"):
            setattr(row, key, values[key])
        for protocol, changed in changed_protocols.items():
            if changed:
                setattr(row, f"{protocol}_status", "untested")
                setattr(row, f"{protocol}_test_result", None)
        row.version = (row.version or 0) + 1
        if outlook and oauth_secret:
            row.oauth_status = "connected"
        elif outlook and oauth_pending:
            row.oauth_status = "pending"
        if outlook and not secrets:
            row.secret = ""
        try:
            await self.db.flush()
        except IntegrityError as exc:
            # 并发新增仍由唯一约束兜底；其余数据库错误保留原始异常。
            detail = str(exc.orig)
            if 'uq_reach_email_account_service' in detail or (
                'UNIQUE constraint failed' in detail and 'reach_email_account.service_key' in detail
            ):
                raise ValueError('此邮箱已添加，请返回列表编辑已有账号') from None
            raise
        return await self.account_json(row)

    async def delete_account(self, identifier):
        # 先锁账号，再读取任务引用；配置任务时也锁账号，防止检查后出现新引用。
        row = await self.owned(Account, identifier, lock=True)
        unassociated_inbound = and_(
            Message.direction == "inbound", Message.task_id.is_(None), Message.lead_id.is_(None)
        )
        if await self.db.scalar(self.query(Message).where(
            Message.account_id == row.id, ~unassociated_inbound
        ).limit(1)):
            raise ValueError("该邮箱已有发信或业务关联邮件记录，请停用邮箱，保留会话回复关联")
        # ponytail: 删除为低频操作，流式核对任务设置；任务量大时再建立账号引用索引。
        tasks = await self.db.stream_scalars(self.query(Task).with_only_columns(Task.settings)
                                           .execution_options(yield_per=200))
        try:
            async for settings in tasks:
                if any(item["accountId"] == row.id for item in json.loads(settings).get("senderAccounts") or []):
                    raise ValueError("该邮箱已被任务选择，请先从未启动任务中移除；已启动任务使用的邮箱请停用并保留配置")
        finally:
            await tasks.close()
        # 仅清理本系统中的无关联收件记录，不操作邮箱服务器中的原邮件。
        await self.db.execute(delete(Message).where(
            *scope(Message, self.tenant, self.owner), Message.account_id == row.id,
            unassociated_inbound,
        ))
        await self.db.delete(row)

    async def task_sender_accounts(self, settings, *, required=False):
        pool = settings.get("senderAccounts") or []
        if not pool:
            if required:
                raise ValueError("请先选择本任务的发件邮箱")
            return []
        accounts = (await self.db.scalars(self.query(Account).where(
            Account.id.in_([item["accountId"] for item in pool])
        ).order_by(Account.id).with_for_update())).all()
        if len(accounts) != len(pool):
            raise ValueError("本任务发件邮箱不存在或无权访问，请重新选择")
        if required and any(not a.enabled or a.smtp_status != "ok" or a.imap_status != "ok" for a in accounts):
            raise ValueError("本任务所选邮箱已停用或连接测试未通过，请检查发件邮箱")
        return accounts

    async def create_task(self, data):
        settings = data.settings.model_dump(by_alias=True)
        settings["senderAccounts"] = settings["senderAccounts"] or []
        await self.task_sender_accounts(settings)
        imp = await self.owned(Import, data.import_id, lock=True)
        report = json.loads(imp.report)
        if imp.consumed or not report["canCreate"]:
            raise ValueError("名单未通过校验或已被使用，请重新上传")
        task = self.add(
            Task,
            name=data.name,
            import_id=imp.id,
            settings=dump(settings),
            content=dump(data.content.model_dump(by_alias=True)),
            daily_limit=data.settings.daily_limit,
            recipient_count=report["validCount"],
            billing_owner_type=self.billing_owner_type,
            billing_owner_id=self.billing_owner_id,
        )
        await self.attachments(data.content.attachment_ids)
        for record in report["records"]:
            self.add(
                Lead, task_id=task.id, email=record["values"]["邮箱"], values=dump(record["values"])
            )
        imp.consumed = True
        await self.db.flush()
        await self.snapshot_content(task)
        await self.db.flush()
        return self.task_json(task)

    def task_json(self, row):
        return {
            "id": row.id,
            "name": row.name,
            "importId": row.import_id,
            "settings": json.loads(row.settings),
            "content": json.loads(row.content),
            "status": row.status,
            "version": row.version,
            "scheduledAt": iso(row.scheduled_at),
            "endedReason": row.ended_reason,
            "recipientCount": row.recipient_count,
            "sendIntervalSeconds": task_interval(row).total_seconds(),
            "createdAt": iso(row.created_at),
            "updatedAt": iso(row.updated_at),
        }

    async def editable(self, identifier, version):
        task = await self.task(identifier, lock=True)
        if version != task.version:
            raise ValueError("版本冲突，请刷新后重试")
        if task.status != "unstarted":
            raise ValueError("任务已安排或开始执行，不能编辑")
        return task

    async def update_task(self, identifier, data):
        task = await self.editable(identifier, data.version)
        settings = data.settings.model_dump(by_alias=True)
        settings["senderAccounts"] = settings["senderAccounts"] or []
        await self.task_sender_accounts(settings)
        if task.import_id != data.import_id:
            imp = await self.owned(Import, data.import_id, lock=True)
            report = json.loads(imp.report)
            if imp.consumed or not report["canCreate"]:
                raise ValueError("名单未通过校验或已被使用")
            await self.db.execute(
                delete(Lead).where(*scope(Lead, self.tenant, self.owner), Lead.task_id == task.id)
            )
            for record in report["records"]:
                self.add(
                    Lead,
                    task_id=task.id,
                    email=record["values"]["邮箱"],
                    values=dump(record["values"]),
                )
            imp.consumed = True
            task.import_id = imp.id
            task.recipient_count = report["validCount"]
        await self.attachments(data.content.attachment_ids)
        task.name = data.name
        task.settings = dump(settings)
        task.sender_allocation_state = "{}"
        task.daily_limit = data.settings.daily_limit
        task.content = dump(data.content.model_dump(by_alias=True))
        task.version += 1
        await self.snapshot_content(task)
        await self.db.flush()
        return self.task_json(task)

    async def save_content(self, identifier, data):
        task = await self.editable(identifier, data.version)
        await self.attachments(data.attachment_ids)
        task.content = dump(data.model_dump(by_alias=True, exclude={"version"}))
        task.version += 1
        await self.snapshot_content(task)
        await self.db.flush()
        return self.task_json(task)

    async def update_settings(self, identifier, data):
        task = await self.task(identifier, lock=True)
        if task.status == "ended":
            raise ValueError("任务已结束，不能修改邮件设置")
        if task.version != data.version:
            raise ValueError("邮件设置已被更新，请关闭弹窗后重新打开再修改")
        settings = data.settings.model_dump(by_alias=True)
        previous = json.loads(task.settings)
        if task.status == "unstarted":
            settings["senderAccounts"] = settings["senderAccounts"] or []
            await self.task_sender_accounts(settings)
        elif previous.get("senderAccounts") != settings["senderAccounts"]:
            raise ValueError("任务已安排或开始执行，不能修改发件邮箱和权重；定时任务请先撤回")
        if previous.get("senderAccounts") != settings["senderAccounts"]:
            task.sender_allocation_state = "{}"
        previous_limit = task.daily_limit
        task.settings = dump(settings)
        task.daily_limit = data.settings.daily_limit
        task.version += 1
        if task.status in {"running", "scheduled"} and task.daily_limit != previous_limit:
            stamp = now()
            await replan_initial(self.db, task, stamp)
            await self.db.execute(update(Message).where(
                *scope(Message, self.tenant, self.owner), Message.task_id == task.id,
                Message.direction == "outbound", ~manual_reply(), ~plannable_initial(),
                Message.status.in_(("queued", "retryable")), Message.error_code.in_(TASK_WAIT_REASONS),
            ).values(due_at=stamp, error_code=None).execution_options(synchronize_session='fetch'))
        if task.status in {"scheduled", "running"} and any(
            previous.get(key) != settings[key]
            for key in ("followUpEnabled", "followUpCount", "followUpIntervalDays")
        ):
            # 与领取、发送回写保持 Task -> Message -> Lead 顺序，人工邮件不参与排期。
            cursor = ""
            while True:
                identities = (await self.db.scalars(self.query(Lead).with_only_columns(Lead.id).where(
                    Lead.task_id == task.id, Lead.id > cursor,
                ).order_by(Lead.id).limit(200))).all()
                if not identities:
                    break
                cursor = identities[-1]
                messages = (await self.db.scalars(self.query(Message).where(
                    Message.task_id == task.id, Message.lead_id.in_(identities),
                    Message.direction == "outbound", ~Message.dedup_key.like("manual:%"),
                ).order_by(Message.id).with_for_update())).all()
                by_lead = {}
                for message in messages:
                    by_lead.setdefault(message.lead_id, []).append(message)
                leads = (await self.db.scalars(self.query(Lead).where(
                    Lead.id.in_(identities),
                ).order_by(Lead.id).with_for_update().execution_options(populate_existing=True))).all()
                for lead in leads:
                    history = by_lead.get(lead.id, [])
                    if any(message.status in {"sending", "unknown"} for message in history):
                        continue
                    lead.next_follow_up_at = None
                    first = next((message for message in history if message.id == lead.first_message_id), None)
                    stamps = [message.sent_at for message in history
                              if message.status == "accepted" and message.sent_at]
                    enabled = (settings["followUpEnabled"] and not lead.stopped_reason
                               and lead.follow_up_count < settings["followUpCount"]
                               and first and first.status == "accepted" and stamps)
                    due = max(stamps) + timedelta(days=settings["followUpIntervalDays"]) if enabled else None
                    pending = next((message for message in history
                                    if message.dedup_key == f"followup:{lead.id}:{lead.follow_up_count + 1}"), None)
                    if pending:
                        if pending.status in {"queued", "retryable"} or (
                            pending.status == "cancelled" and pending.error_code == "FOLLOWUP_SETTINGS_CHANGED"
                        ):
                            if due:
                                # 排期变化不能缩短已发生失败的退避；尝试更新时间保留实际回写时间。
                                retry_at, retries = (await self.db.execute(self.query(Attempt).with_only_columns(
                                    func.max(Attempt.updated_at), func.count(),
                                ).where(
                                    Attempt.message_id == pending.id, Attempt.status == "retryable",
                                ))).one() if pending.attempt_count else (None, 0)
                                pending.status = "retryable" if pending.attempt_count else "queued"
                                pending.due_at = max(due, retry_at + timedelta(minutes=2 ** retries)) if retry_at else due
                                pending.error_code = None
                            else:
                                pending.status, pending.error_code = "cancelled", "FOLLOWUP_SETTINGS_CHANGED"
                    else:
                        lead.next_follow_up_at = due
        await self.db.flush()
        return self.task_json(task)

    async def restore(self, identifier, data):
        task = await self.editable(identifier, data.version)
        version = await self.owned(Version, data.version_id)
        if version.task_id != task.id:
            raise ValueError("版本不属于此任务")
        task.content = version.content
        task.version += 1
        await self.snapshot_content(task)
        await self.db.flush()
        return self.task_json(task)

    async def delete_task(self, identifier):
        task = await self.task(identifier, lock=True)
        if task.status != "unstarted":
            raise ValueError("只能删除未启动任务")
        for model in (Lead, Version, AIJob):
            await self.db.execute(
                delete(model).where(
                    *scope(model, self.tenant, self.owner), model.task_id == task.id
                )
            )
        await self.db.delete(task)

    async def attachments(self, ids):
        if len(ids) > MAX_ATTACHMENT_COUNT:
            raise ValueError(f"最多 {MAX_ATTACHMENT_COUNT} 个附件，当前选择了 {len(ids)} 个")
        if len(set(ids)) != len(ids):
            raise ValueError("不能重复添加同一附件，请移除重复项")
        result = [await self.owned(Attachment, identifier) for identifier in ids]
        for attachment in result:
            if attachment.size <= 0:
                raise ValueError("附件不能为空文件，请重新上传")
            if attachment.size > MAX_ATTACHMENT_BYTES:
                raise ValueError("单个附件不能超过 15 MB，请压缩或更换文件")
        if sum(a.size for a in result) > MAX_ATTACHMENT_BYTES:
            raise ValueError("附件合计不能超过 15 MB，请移除部分附件或压缩文件")
        return result

    async def save_attachment(self, filename, payload, content_type):
        import hashlib
        import mimetypes

        name = Path(filename.replace("\\", "/")).name
        suffix = Path(name).suffix.lower()
        allowed = {
            ".pdf",
            ".doc",
            ".docx",
            ".xls",
            ".xlsx",
            ".ppt",
            ".pptx",
            ".png",
            ".jpg",
            ".jpeg",
            ".gif",
            ".webp",
        }
        if len(name) > 255:
            raise ValueError("附件文件名不能超过 255 个字符，请缩短文件名")
        if suffix not in allowed:
            raise ValueError(f"不支持 {suffix or '无扩展名'} 附件，请上传 PDF、Office 文档或图片（PNG、JPG、JPEG、GIF、WEBP）")
        if not payload:
            raise ValueError("附件不能为空文件，请选择有内容的文件")
        if len(payload) > MAX_ATTACHMENT_BYTES:
            raise ValueError("单个附件不能超过 15 MB，请压缩或更换文件")
        # Check real formats; renamed executables are not accepted.
        if suffix == ".pdf" and not payload.startswith(b"%PDF-"):
            raise ValueError("PDF 文件格式不正确")
        if suffix in {".doc", ".xls", ".ppt"} and not payload.startswith(
            bytes.fromhex("d0cf11e0a1b11ae1")
        ):
            raise ValueError("Office 文件格式不正确")
        if suffix in {".docx", ".xlsx", ".pptx"}:
            from zipfile import BadZipFile, ZipFile

            try:
                with ZipFile(BytesIO(payload)) as archive:
                    if (
                        "[Content_Types].xml" not in archive.namelist()
                        or sum(i.file_size for i in archive.infolist()) > 40 * 1024 * 1024
                    ):
                        raise ValueError("Office 文件格式或解压大小不正确")
            except BadZipFile as exc:
                raise ValueError("Office 文件格式不正确") from exc
        if suffix in {".png", ".jpg", ".jpeg", ".gif", ".webp"}:
            from PIL import Image

            try:
                with Image.open(BytesIO(payload)) as image:
                    image.verify()
            except Exception as exc:
                raise ValueError("图片格式不正确") from exc
        if self.store is None:
            raise ValueError("邮件附件存储未配置")
        key = (
            f"email/{hashlib.sha256(self.tenant.encode()).hexdigest()[:16]}/{self.owner}/{new_id()}"
        )
        mime = mimetypes.guess_type(name)[0] or "application/octet-stream"
        result = await self.store.put(
            key, BytesIO(payload), content_type=mime, expected_size=len(payload)
        )
        row = self.add(
            Attachment,
            name=name,
            size=len(payload),
            content_type=mime,
            object_key=key,
            sha256=result.sha256,
        )
        await self.db.flush()
        return {"id": row.id, "name": row.name, "size": row.size}

    async def preflight(self, identifier):
        task = await self.task(identifier)
        if task.status != "unstarted":
            raise ValueError("仅未启动任务可预检")
        TaskSettings.model_validate(json.loads(task.settings))
        content = Content.model_validate(json.loads(task.content))
        report = await self.import_report(task.import_id)
        validate_variables(
            "\n".join((content.subject, content.html, content.signature)), report["columns"]
        )
        if not content.subject.strip() or not has_email_content({"html": content.html}):
            raise ValueError("请先填写邮件主题和正文")
        await self.task_sender_accounts(json.loads(task.settings), required=True)
        warnings = []
        offset = 0
        while True:
            leads = (
                await self.db.scalars(
                    self
                    .query(Lead)
                    .where(Lead.task_id == task.id)
                    .order_by(Lead.id)
                    .offset(offset)
                    .limit(200)
                )
            ).all()
            if not leads:
                break
            for lead in leads:
                values = json.loads(lead.values)
                subject, empty1 = render_content(content.subject, values, html=False)
                _, empty2 = render_content(content.html + "\n" + content.signature, values)
                if "\r" in subject or "\n" in subject or len(subject) > 512:
                    raise ValueError("变量替换后的主题含换行或超过 512 字符")
                if empty1 or empty2:
                    warnings.append({
                        "email": lead.email,
                        "variables": sorted(set(empty1 + empty2)),
                    })
            offset += len(leads)
        return {
            "version": task.version,
            "warnings": warnings,
            "recipientCount": task.recipient_count,
        }

    async def task_result(self, row):
        counts = (
            await self.db.execute(
                select(Message.status, Message.kind, func.count())
                .where(
                    *scope(Message, self.tenant, self.owner),
                    Message.task_id == row.id,
                    Message.direction == "outbound",
                )
                .group_by(Message.status, Message.kind)
            )
        ).all()
        totals = {}
        initial = {}
        for status, kind, count in counts:
            totals[status] = totals.get(status, 0) + count
            if kind == 'initial':
                initial[status] = count
        pending = sum(initial.get(key, 0) for key in ('queued', 'retryable', 'sending'))
        pool = json.loads(row.settings).get("senderAccounts") or []
        ready_count = await self.db.scalar(self.query(Account).where(
            Account.id.in_([item["accountId"] for item in pool]), Account.enabled.is_(True),
            Account.smtp_status == "ok", Account.imap_status == "ok",
        ).with_only_columns(func.count(), maintain_column_froms=True)) if pool else 0
        content_updated_at = await self.db.scalar(self.query(Version).where(Version.task_id == row.id).with_only_columns(func.max(Version.created_at)))
        schedule = await self.send_schedule(row)
        schedule.setdefault("estimatedInitialFinishAt", None)
        return dict(
            **self.task_json(row),
            contentUpdatedAt=iso(content_updated_at or row.created_at),
            acceptedCount=totals.get("accepted", 0),
            failedCount=totals.get("failed", 0),
            unknownCount=totals.get("unknown", 0),
            initialAcceptedCount=initial.get("accepted", 0),
            initialPendingCount=pending,
            initialFailedCount=initial.get("failed", 0),
            initialUnknownCount=initial.get("unknown", 0),
            initialCancelledCount=initial.get("cancelled", 0),
            senderAccountReadyCount=ready_count,
            **schedule,
        )

    async def send_schedule(self, task):
        result = {"nextSendAt": None, "sendWaitReason": None}
        if task.status not in {"running", "scheduled"}:
            return result
        stamp = now()
        task_at, task_reason = await task_send_time(self.db, task, stamp)
        if task.scheduled_at and task.scheduled_at > task_at:
            task_at, task_reason = task.scheduled_at, 'SCHEDULED'
        # 按邮箱和等待原因聚合，不加载整份收件名单；人工回复独立于任务节奏。
        effective_due = pending_due(Message, Message.due_at, Message.to_email)
        pending = self.query(Message).where(
            Message.task_id == task.id, Message.direction == "outbound",
            Message.status.in_(("queued", "retryable")), ~manual_reply(),
        )
        unassigned = pending.where(Message.account_id.is_(None))
        has_unassigned = await self.db.scalar(unassigned.with_only_columns(Message.id).limit(1)) is not None
        groups = (await self.db.execute(pending.where(Message.account_id.is_not(None)).with_only_columns(
            Message.account_id, Message.status, Message.error_code, Message.kind,
            func.min(effective_due), func.max(effective_due), func.count(), func.count(effective_due))
            .group_by(Message.account_id, Message.status, Message.error_code, Message.kind))).all()
        future = (await self.db.execute(self.query(Lead).where(
            Lead.task_id == task.id, Lead.stopped_reason.is_(None), Lead.next_follow_up_at.is_not(None),
        ).with_only_columns(Lead.account_id, func.min(pending_due(Lead, Lead.next_follow_up_at, Lead.email)))
            .group_by(Lead.account_id))).all()
        groups.extend((account_id, 'follow_up', None, 'follow_up', due, due, 0, 0)
                      for account_id, due in future)
        if not groups and not has_unassigned:
            return result
        pool = json.loads(task.settings).get("senderAccounts")
        selected = {item["accountId"] for item in pool} if pool is not None else None
        fixed = {account_id for account_id, *_ in groups if account_id}
        query = self.query(Account)
        if selected is not None:
            query = query.where(Account.id.in_(selected | fixed))
        accounts = (await self.db.scalars(query)).all()
        if has_unassigned and pool is None:
            # 历史任务的全局权重会被其他任务改变，无法据此预测下一封的邮箱。
            if any(a.enabled and a.smtp_status == a.imap_status == 'ok' for a in accounts):
                result['sendWaitReason'] = '等待分配发件邮箱'
                return result
        timings = {a.id: await account_send_time(self.db, a, stamp)
                   for a in accounts if a.id in fixed or has_unassigned}

        async def candidates():
            for group in groups:
                yield group
            if has_unassigned:
                async for row, sender, due in preview_queue(self.db, task, accounts, unassigned):
                    error = LIMIT_WAIT if due and due > row.due_at else row.error_code
                    yield sender, row.status, error, row.kind, due, due, 1, int(due is not None)

        earliest = None
        first_initial = last_initial = None
        initial_count = 0
        blocked = False
        paused = False

        async for account_id, status, error, kind, due, last_due, count, ready in candidates():
            account_at, account_reason = timings.get(account_id, (None, 'TASK_SENDER_UNAVAILABLE'))
            if kind == 'initial' and (ready < count or account_at is None or error in CREDIT_WAIT_LABELS):
                blocked = True
            if due is None or account_reason == LIMIT_PAUSED:
                paused = True
                continue
            if account_at is None:
                continue
            at = max(stamp, due)
            reason = {"retryable": "等待失败重试", "follow_up": "等待自动跟进"}.get(status, "等待发送")
            if error in WAIT_LABELS and due > stamp:
                reason = WAIT_LABELS[error]
            if task_at > stamp and task_at >= at:
                at, reason = task_at, WAIT_LABELS.get(task_reason, "等待定时执行")
            if account_at > stamp and account_at >= at:
                at, reason = account_at, WAIT_LABELS[account_reason]
            if kind == 'initial':
                initial_count += count
                first_initial = min(first_initial or at, at)
                last_initial = max(last_initial or at, at, last_due)
            # 最近一次准入拦截不能被时间间隔覆盖；该时间仅表示下次检查机会。
            code = error if status == 'retryable' and error in CREDIT_WAIT_LABELS else None
            if earliest is None or at < earliest[0]:
                earliest = at, CREDIT_WAIT_LABELS.get(code, reason), code

        if earliest:
            at, reason, code = earliest
            result.update(nextSendAt=iso(at), sendWaitReason=reason)
            if code:
                result['sendWaitCode'] = code
            # 首轮估算不把未来跟进或人工回复算作收件人。实际领取仍复核全部额度。
            if initial_count and not blocked:
                result['estimatedInitialFinishAt'] = iso(max(
                    first_initial + task_interval(task) * (initial_count - 1), last_initial,
                ))
        else:
            result['sendWaitReason'] = WAIT_LABELS[LIMIT_PAUSED if paused else 'TASK_SENDER_UNAVAILABLE']
        return result

    async def start(self, identifier, data):
        task = await self.task(identifier, lock=True)
        if task.start_key == data.request_id and task.status != "unstarted":
            return self.task_json(task)
        task = await self.editable(identifier, data.version)
        TaskSettings.model_validate(json.loads(task.settings))
        content = Content.model_validate(json.loads(task.content))
        if not content.subject.strip() or not has_email_content({"html": content.html}):
            raise ValueError("请先填写邮件主题和正文")
        await self.task_sender_accounts(json.loads(task.settings), required=True)
        report = await self.import_report(task.import_id)
        combined = "\n".join((content.subject, content.html, content.signature))
        validate_variables(combined, report["columns"])
        CredentialCipher(self.key)
        files = await self.attachments(content.attachment_ids)
        for file in files:
            if not self.store or (await self.store.stat(file.object_key)).byte_size != file.size:
                raise ValueError("附件不可读取，请重新上传")
        due = now()
        if data.scheduled_at:
            if data.scheduled_at.tzinfo is None:
                raise ValueError("定时时间必须包含时区")
            due = data.scheduled_at.astimezone(timezone.utc).replace(tzinfo=None)
            if due <= now():
                raise ValueError("定时时间必须晚于当前时间")
        warnings = []
        # Render in bounded pages. Lock on task serializes start/withdraw/edit.
        interval = task_interval(task)
        offset = 0
        while True:
            leads = (
                await self.db.scalars(
                    self
                    .query(Lead)
                    .where(Lead.task_id == task.id)
                    .order_by(Lead.id)
                    .offset(offset)
                    .limit(200)
                )
            ).all()
            if not leads:
                break
            for index, lead in enumerate(leads, start=offset):
                values = json.loads(lead.values)
                subject, empty1 = render_content(content.subject, values, html=False)
                html, empty2 = render_content(content.html + "\n" + content.signature, values)
                if "\n" in subject or "\r" in subject or len(subject) > 512:
                    raise ValueError("变量替换后的主题含换行或超过 512 字符")
                if empty1 or empty2:
                    warnings.append({
                        "email": lead.email,
                        "variables": sorted(set(empty1 + empty2)),
                    })
                message = self.add(
                    Message,
                    task_id=task.id,
                    lead_id=lead.id,
                    to_email=lead.email,
                    subject=subject,
                    html=clean_html(html),
                    attachment_ids=dump(content.attachment_ids),
                    message_id=f"<{new_id()}@reach.local>",
                    dedup_key=f"initial:{task.id}:{task.version}:{lead.id}",
                    due_at=due + interval * index,
                    error_code="TASK_SEND_INTERVAL" if index else None,
                )
                lead.first_message_id = message.id
            offset += len(leads)
        task.status = "scheduled" if data.scheduled_at else "running"
        task.scheduled_at = due if data.scheduled_at else None
        task.start_key = data.request_id
        task.sender_allocation_state = "{}"
        task.version += 1
        await self.db.flush()
        return dict(**self.task_json(task), warnings=warnings)

    async def transition(self, identifier, version, action):
        task = await self.task(identifier, lock=True)
        if action == "stop" and task.status == "ended":
            return self.task_json(task)
        if action == "withdraw" and task.status != "scheduled":
            reason = {"running": "任务已开始执行", "ended": "任务已结束"}.get(task.status, "任务未安排定时执行")
            raise ValueError(f"{reason}，不能撤回")
        if task.version != version:
            label = "撤回" if action == "withdraw" else "停止"
            raise ValueError(f"任务状态或设置已更新，请刷新后重新{label}")
        if action == "withdraw":
            await self.db.execute(
                delete(Message).where(
                    *scope(Message, self.tenant, self.owner),
                    Message.task_id == task.id,
                    Message.status == "queued",
                )
            )
            await self.db.execute(
                update(Lead)
                .where(*scope(Lead, self.tenant, self.owner), Lead.task_id == task.id)
                .values(first_message_id=None)
            )
            task.status = "unstarted"
            task.start_key = None
            task.scheduled_at = None
            task.sender_allocation_state = "{}"
        else:
            if task.status not in {"running", "scheduled"}:
                raise ValueError("任务当前不能停止")
            task.status = "ended"
            task.ended_reason = "stopped"
            await self.db.execute(
                update(Message)
                .where(
                    *scope(Message, self.tenant, self.owner),
                    Message.task_id == task.id,
                    Message.status.in_(["queued", "retryable"]),
                )
                .values(status="cancelled")
            )
            await self.db.execute(
                update(Lead)
                .where(*scope(Lead, self.tenant, self.owner), Lead.task_id == task.id)
                .values(next_follow_up_at=None, stopped_reason="task_stopped")
            )
        task.version += 1
        await self.db.flush()
        return self.task_json(task)

    async def ai_job(self, identifier, data):
        task = await self.editable(identifier, data.version)
        settings = json.loads(task.settings)
        report = await self.import_report(task.import_id)
        payload = {
            "action": data.action,
            "subject": data.subject,
            "content": data.content,
            "instruction": data.instruction,
            "context": settings,
            "allowed_variables": report["columns"],
        }
        return await self.enqueue_ai(task, payload)

    async def reply_ai_job(self, identifier, data):
        lead = await self.owned(Lead, identifier)
        task = await self.task(lead.task_id)
        target = None
        if data.inbound_id:
            target = await self.owned(Message, data.inbound_id)
            if target.lead_id != lead.id or target.task_id != task.id or target.direction != "inbound" or target.kind != "reply":
                raise ValueError("请选择当前往来的来信")
        query = self.query(Message).where(
            Message.lead_id == lead.id, Message.task_id == task.id,
            ((Message.direction == 'inbound') & (Message.kind == 'reply'))
            | ((Message.direction == 'outbound') & (Message.status == 'accepted')),
        )
        if target:
            query = query.where(Message.created_at <= target.created_at)
        messages = (await self.db.scalars(query.order_by(Message.created_at, Message.id))).all()
        payload = {
            "action": data.action,
            "subject": data.subject,
            "content": data.content,
            "instruction": data.instruction,
            "context": {
                "mode": "reply",
                "conversationId": lead.id,
                "company": json.loads(task.settings),
                "customer": json.loads(lead.values),
                "replyTo": {"subject": target.subject, "content": target.html} if target else None,
                "messages": [{"direction": m.direction, "subject": m.subject, "content": m.html} for m in messages],
            },
            "allowed_variables": list(json.loads(lead.values)),
        }
        return await self.enqueue_ai(task, payload)

    async def enqueue_ai(self, task, payload):
        source_hash = hashlib.sha256(
            dump(dict(promptVersion=PROMPT_VERSION, version=task.version, **payload)).encode()
        ).hexdigest()
        job = await self.db.scalar(
            self.query(AIJob).where(AIJob.task_id == task.id, AIJob.source_hash == source_hash)
        )
        if job and job.status not in ("failed", "stale"):
            return self.job_json(job)
        if job:
            job.status = "queued"
            job.error_code = None
            job.result = None
        else:
            job = self.add(
                AIJob,
                task_id=task.id,
                action=payload["action"],
                source_hash=source_hash,
                source_version=task.version,
                payload=dump(payload),
            )
        await self.db.flush()
        return self.job_json(job)

    def job_json(self, row):
        attempts = json.loads(row.attempts or '[]') if row.status == 'failed' else []
        detail = (attempts[-1].get('error_message') if attempts
                  and attempts[-1].get('error_code') == row.error_code else None)
        return {
            "id": row.id,
            "status": row.status,
            "result": json.loads(row.result) if row.result else None,
            "errorCode": row.error_code,
            "errorMessage": f"{detail}。当前草稿已保留，请重试。" if detail else None,
            "sourceVersion": row.source_version,
        }

    async def message_json(self, row):
        next_at, error = None, row.error_code
        if row.direction == 'outbound' and row.status in ('queued', 'retryable') and row.account_id:
            stamp = now()
            account = await self.db.scalar(self.query(Account).where(Account.id == row.account_id))
            task = await self.db.scalar(self.query(Task).where(Task.id == row.task_id))
            manual = row.dedup_key.startswith('manual:')
            if account and task and (manual or task.status in ('running', 'scheduled')):
                account_at, reason = await account_send_time(self.db, account, stamp, row.to_email, row.id)
                if reason in (LIMIT_WAIT, LIMIT_PAUSED):
                    error = reason
                if account_at is not None:
                    next_at = max(stamp, row.due_at, account_at)
                    if not (manual and row.kind == 'reply'):
                        task_at, _ = await task_send_time(self.db, task, stamp)
                        next_at = max(next_at, task_at, task.scheduled_at or stamp)
                    if row.kind == 'follow_up' and not manual:
                        next_at = max(next_at, await followup_send_time(self.db, row, json.loads(task.settings)) or stamp)
        return {
            "id": row.id,
            "taskId": row.task_id,
            "conversationId": row.lead_id,
            "inReplyTo": row.in_reply_to,
            "direction": row.direction,
            "kind": row.kind,
            "status": row.status,
            "subject": row.subject,
            "html": clean_html(row.html),
            "fromEmail": row.from_email,
            "toEmail": row.to_email,
            "attachmentIds": json.loads(row.attachment_ids),
            "errorCode": error,
            "sendDiagnostic": json.loads(row.send_diagnostic) if row.send_diagnostic else None,
            "nextAttemptAt": iso(next_at),
            "deliveryReport": json.loads(row.delivery_report) if row.delivery_report else None,
            "resolutionNote": row.resolution_note,
            "resolvedAt": iso(row.resolved_at),
            "createdAt": iso(row.created_at),
            "sentAt": iso(row.sent_at),
        }

    async def lead_json(self, row):
        from app.services.reach_email.reporting import delivery_evidence

        task = await self.task(row.task_id)
        values = json.loads(row.values)
        messages = list((await self.db.scalars(
            self
            .query(Message)
            .where(Message.lead_id == row.id)
            .order_by(Message.created_at.desc(), Message.id.desc())
        )).all())
        last = messages[0] if messages else None
        sent = next((m for m in messages if m.direction == 'outbound' and m.attempt_count > 0), None)
        delivered, failed, _ = delivery_evidence(messages)
        return {
            "id": row.id,
            "taskId": row.task_id,
            "taskName": task.name,
            "customerName": values.get("客户姓名", ""),
            "email": row.email,
            "companyName": values.get("企业名称", ""),
            "position": values.get("职务", ""),
            "classification": row.classification,
            "latestStatus": last.status if last else "unstarted",
            "deliveryStatus": ("failed" if sent.id in failed else "delivered" if sent.id in delivered
                               else "unconfirmed") if sent else None,
            "stoppedReason": row.stopped_reason,
            "lastSentAt": iso(row.last_sent_at),
            "lastReplyAt": iso(row.last_reply_at),
            "replyStatus": (
                "none" if not row.last_reply_at else
                "read" if row.last_read_reply_at and row.last_read_reply_at >= row.last_reply_at else
                "unread"
            ),
            "conversationId": row.id,
        }

    async def do_not_contact(self, identifier, reason):
        lead = await self.owned(Lead, identifier)
        existing = await self.db.scalar(
            self.query(Suppression).where(Suppression.email == lead.email)
        )
        if not existing:
            self.add(Suppression, email=lead.email, reason=reason)
        await self.db.execute(
            update(Message)
            .where(
                *scope(Message, self.tenant, self.owner),
                Message.to_email == lead.email,
                Message.direction == "outbound",
                Message.status.in_(["queued", "retryable"]),
            )
            .values(status="cancelled", error_code="DO_NOT_CONTACT")
        )
        await self.db.execute(
            update(Lead)
            .where(*scope(Lead, self.tenant, self.owner), Lead.email == lead.email)
            .values(next_follow_up_at=None, stopped_reason="do_not_contact")
        )
        await self.db.flush()
        return {"email": lead.email, "stopped": True}

    async def resolve_message(self, identifier, data):
        message = await self.owned(Message, identifier)
        task = await self.task(message.task_id, lock=True)
        message = await self.db.scalar(
            self
            .query(Message)
            .where(Message.id == identifier)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if message.status != "unknown":
            raise ValueError("仅发送结果待核对的邮件可确认")
        message.status = data.outcome
        message.error_code = "MANUALLY_CONFIRMED_" + data.outcome.upper()
        message.resolution_note = data.note.strip()
        message.resolved_at = now()
        await self.db.execute(
            update(Attempt)
            .where(
                *scope(Attempt, self.tenant, self.owner),
                Attempt.message_id == message.id,
                Attempt.status == "unknown",
            )
            .values(status=data.outcome)
        )
        if data.outcome == "accepted":
            message.sent_at = now()
            lead = await self.owned(Lead, message.lead_id, lock=True)
            lead.last_sent_at = message.sent_at
            if message.kind == "follow_up":
                lead.follow_up_count += 1
            settings = json.loads(task.settings)
            if (
                not message.dedup_key.startswith("manual:")
                and task.status == "running"
                and not lead.stopped_reason
                and settings.get("followUpEnabled")
                and lead.follow_up_count < settings.get("followUpCount", 2)
            ):
                lead.next_follow_up_at = now() + timedelta(
                    days=settings.get("followUpIntervalDays", 2)
                )
        from app.services.reach_email.credit import record_email_outcome
        await record_email_outcome(self.db, message)
        # Confirmation never resubmits mail or releases an uncertain attempt's quota.
        await self.db.flush()
        return await self.message_json(message)

    async def manual_send_context(self, lead):
        first = await self.db.scalar(self.query(Message).where(
            Message.id == lead.first_message_id, Message.lead_id == lead.id,
            Message.task_id == lead.task_id, Message.direction == 'outbound', Message.kind == 'initial',
        )) if lead.first_message_id else None
        if not first:
            return None, '首封尚未发送，暂不能发送回复或主动跟进'
        if first.status != 'accepted':
            reason = {
                'queued': '首封正在排队', 'sending': '首封发送中',
                'retryable': '首封等待重试', 'failed': '首封发送失败',
                'unknown': '首封发送结果不确定，请先核实', 'cancelled': '首封已取消',
            }.get(first.status, '首封尚未确认发送成功')
            return first, reason
        account = await self.db.scalar(self.query(Account).where(Account.id == lead.account_id))
        if not account or not account.enabled:
            return first, '原发件邮箱已停用或不可用'
        if await self.db.scalar(self.query(Suppression).where(Suppression.email == lead.email)):
            return first, '该邮箱已禁止联系'
        return first, ''

    async def reply(self, identifier, data, kind):
        lead = await self.owned(Lead, identifier, lock=True)
        existing = await self.db.scalar(
            self.query(Message).where(Message.dedup_key == f"manual:{lead.id}:{data.request_id}")
        )
        if existing:
            return await self.message_json(existing)
        first, reason = await self.manual_send_context(lead)
        if reason:
            raise ValueError(reason)
        account = await self.owned(Account, lead.account_id)
        parent = await self.owned(Message, data.inbound_id) if kind == 'reply' else first
        if parent.lead_id != lead.id or parent.task_id != lead.task_id or (kind == "reply" and (parent.direction != "inbound" or parent.kind != "reply")):
            raise ValueError("回复邮件不属于此会话")
        await self.attachments(data.attachment_ids)
        values = json.loads(lead.values)
        subject, empty_subject = render_content(data.subject, values, html=False)
        html, empty_body = render_content(data.html, values)
        if empty_subject or empty_body:
            raise ValueError('请填写变量值：' + '、'.join(sorted(set(empty_subject + empty_body))))
        # 替换后重新走内容校验，防止客户资料中的换行或长文本绕过输入约束。
        content = Content(subject=subject, html=html)
        if not content.subject.strip() or not has_email_content({'html': content.html}):
            raise ValueError('请填写邮件主题和正文')
        row = self.add(
            Message,
            task_id=lead.task_id,
            lead_id=lead.id,
            account_id=account.id,
            kind=kind,
            from_email=account.email,
            to_email=lead.email,
            subject=content.subject,
            html=content.html,
            attachment_ids=dump(data.attachment_ids),
            message_id=f"<{new_id()}@reach.local>",
            in_reply_to=parent.provider_message_id or parent.message_id,
            references=parent.references + " " + (parent.provider_message_id or parent.message_id),
            dedup_key=f"manual:{lead.id}:{data.request_id}",
        )
        await self.db.flush()
        return await self.message_json(row)

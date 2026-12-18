"""调度与页面共用发送时间计算；查询只读取本租户、本用户的持久化记录。"""

import json
from contextlib import aclosing
from datetime import timedelta
from itertools import pairwise

from sqlalchemy import and_, func, or_, select, update

from app.services.reach_email.models import Account, Attempt, Lead, Message, SendRestriction
from app.services.reach_email.send_limits import (
    LIMIT_PAUSED,
    LIMIT_WAIT,
    restriction_time,
    restrictions,
)

TASK_WAIT_REASONS = ('TASK_DAILY_LIMIT', 'TASK_SEND_INTERVAL')
WAIT_LABELS = {
    'TASK_DAILY_LIMIT': '已达任务 24 小时发送上限',
    'TASK_SEND_INTERVAL': '等待均匀发送间隔',
    'ACCOUNT_SEND_INTERVAL': '等待邮箱发送间隔',
    'ACCOUNT_HOURLY_LIMIT': '已达邮箱每小时发送上限',
    'ACCOUNT_DAILY_LIMIT': '已达邮箱 24 小时发送上限',
    'TASK_SENDER_UNAVAILABLE': '发件邮箱不可用',
    LIMIT_WAIT: '服务商限流，等待重试',
    LIMIT_PAUSED: '服务商持续限流，已暂停，请处理后恢复',
    'PROVIDER_PUBLISHED_LIMIT': '已达服务商公开额度对应的平台控制上限',
}


def manual_reply():
    return and_(Message.kind == 'reply', Message.dedup_key.like('manual:%'))


def task_interval(task):
    return timedelta(days=1) / task.daily_limit


def sender_allocations(task, accounts):
    """按领取顺序推演平滑加权轮转。只有 Worker 领取时才会写回新权重。"""
    pool = json.loads(task.settings).get('senderAccounts')
    if pool is None:
        eligible = [a for a in accounts if a.enabled and a.smtp_status == a.imap_status == 'ok']
        weights = {a.id: a.weight for a in eligible}
        previous = {a.id: a.current_weight for a in eligible}
    else:
        weights = {item['accountId']: item['weight'] for item in pool}
        previous = json.loads(task.sender_allocation_state or '{}')
    if not weights or not weights.keys() <= {a.id for a in accounts}:
        return
    total = sum(weights.values())
    while True:
        current = {key: previous.get(key, 0) + weight for key, weight in weights.items()}
        selected = max(current, key=lambda key: (current[key], key))
        current[selected] -= total
        yield selected, current
        previous = current


def allocate_sender(task, accounts):
    """领取单封邮件时只推进一次轮转。"""
    return next(sender_allocations(task, accounts), (None, {}))


async def preview_queue(db, task, accounts, query):
    """仅按 due_at、id 流式读取排期字段。已绑定的邮件不消耗轮转位置。"""
    allocations = sender_allocations(task, accounts)
    # 未分配的邮件无法用 Message.account_id 关联局部限流，按预览得到的邮箱匹配。
    limits = (await db.execute(select(
        SendRestriction.account_id, SendRestriction.scope, SendRestriction.target, SendRestriction.retry_at,
    ).where(
        SendRestriction.tenant_id == task.tenant_id, SendRestriction.owner_id == task.owner_id,
        SendRestriction.account_id.in_([a.id for a in accounts]),
        SendRestriction.scope.in_(('recipient', 'recipient_domain', 'message')),
    ))).all()
    releases = {(account_id, scope, target): retry_at for account_id, scope, target, retry_at in limits}
    rows = await db.stream(query.where(
        Message.task_id == task.id, Message.tenant_id == task.tenant_id, Message.owner_id == task.owner_id,
    ).outerjoin(Lead, and_(
        Lead.id == Message.lead_id, Lead.task_id == Message.task_id,
        Lead.tenant_id == Message.tenant_id, Lead.owner_id == Message.owner_id,
    )).with_only_columns(
        Message.id, Message.status, Message.kind, Message.error_code, Message.due_at, Message.to_email,
        func.coalesce(Message.account_id, Lead.account_id).label('sender'),
    ).order_by(Message.due_at, Message.id).execution_options(yield_per=256))
    try:
        async for row in rows:
            sender = row.sender or next(allocations, (None, None))[0]
            due = row.due_at
            if releases:
                recipient = row.to_email.lower()
                for scope, target in (('message', row.id), ('recipient', recipient),
                                      ('recipient_domain', recipient.rsplit('@', 1)[-1])):
                    release = releases.get((sender, scope, target), due)
                    if release is None:
                        due = None
                        break
                    due = max(due, release)
            yield row, sender, due
    finally:
        await rows.close()


def plannable_initial():
    return and_(
        Message.direction == 'outbound', Message.kind == 'initial',
        Message.status == 'queued', Message.attempt_count == 0,
        ~Message.dedup_key.like('manual:%'),
        or_(Message.error_code.is_(None), Message.error_code.in_(TASK_WAIT_REASONS)),
    )


async def recovery_prefix(db, task, query, rows, stamp):
    """按真实放行时间找最早可发的一封，保留它及其之前的轮转顺序。"""
    pool = json.loads(task.settings).get('senderAccounts')
    account_query = select(Account).where(
        Account.tenant_id == task.tenant_id, Account.owner_id == task.owner_id)
    if pool is not None:
        ids = {item['accountId'] for item in pool} | {row.account_id for row in rows if row.account_id}
        account_query = account_query.where(Account.id.in_(ids))
    accounts = (await db.scalars(account_query)).all()
    # 从队首原到期时间算起，区分刚解除限流和已经放行很久的邮箱。
    releases = {a.id: (await account_send_time(db, a, rows[0].due_at))[0] for a in accounts}
    earliest = None
    position = keep = 0
    queue = preview_queue(db, task, accounts, query.where(Message.due_at <= stamp))
    async with aclosing(queue):
        async for row, sender, due in queue:
            position += 1
            if earliest is not None and row.due_at >= earliest:
                break
            release = releases.get(sender)
            if release is None or due is None:
                continue
            at = max(release, due)
            if at <= stamp and (earliest is None or at < earliest):
                earliest = at
                keep = position
    return keep


async def replan_initial(db, task, stamp, *, recovering=False):
    """调用方已锁定任务。只改未尝试的首封，保留邮箱归属、重试退避和服务商限制。"""
    start, reason = await task_send_time(db, task, stamp)
    start = max(start, task.scheduled_at or stamp)
    interval = task_interval(task)
    query = select(Message).where(
        Message.tenant_id == task.tenant_id, Message.owner_id == task.owner_id,
        Message.task_id == task.id, plannable_initial(),
    )
    rows = (await db.execute(query.with_only_columns(Message.id, Message.due_at, Message.account_id)
        .order_by(Message.due_at, Message.id).with_for_update())).all()
    if not rows:
        return
    keep = 0
    if recovering and start <= stamp:
        keep = await recovery_prefix(db, task, query, rows, stamp)
        # 若重复时间仅出现在保留的队首，即使后面的邮件陆续到期也不再重排。
        if keep > 1 and not any(
            a.due_at == b.due_at for a, b in pairwise(rows[keep - 1:])
        ):
            return
    await db.execute(update(Message), [
        {'id': row.id, 'due_at': start + interval * index,
         'error_code': 'TASK_SEND_INTERVAL' if index else reason}
        for index, row in enumerate(rows[keep:], start=1 if keep else 0)
    ])


def attempt_query(row, since, **filters):
    conditions = [Attempt.tenant_id == row.tenant_id, Attempt.owner_id == row.owner_id,
                  Attempt.created_at >= since]
    conditions.extend(Attempt.account_id.in_(value) if key == 'account_ids'
                      else getattr(Attempt, key) == value for key, value in filters.items())
    if 'task_id' in filters:
        replies = select(Message.id).where(Message.tenant_id == row.tenant_id,
            Message.owner_id == row.owner_id, manual_reply())
        conditions.append(Attempt.message_id.not_in(replies))
    return select(Attempt).where(*conditions)


async def quota_time(db, row, stamp, hours, limit, **filters):
    query = attempt_query(row, stamp - timedelta(hours=hours), **filters)
    # 调低限额后可能已有超额记录，需等足够多的记录移出窗口，而非仅等最早一封。
    boundary = await db.scalar(query.with_only_columns(Attempt.created_at)
        .order_by(Attempt.created_at.desc()).offset(limit - 1).limit(1))
    return boundary + timedelta(hours=hours, seconds=1) if boundary else stamp


async def task_send_time(db, task, stamp):
    query = attempt_query(task, stamp - timedelta(hours=24), task_id=task.id)
    last = await db.scalar(query.with_only_columns(func.max(Attempt.created_at)))
    paced = last + task_interval(task) if last else stamp
    quota = await quota_time(db, task, stamp, 24, task.daily_limit, task_id=task.id)
    if quota > stamp and quota >= paced:
        return quota, 'TASK_DAILY_LIMIT'
    if paced > stamp:
        return paced, 'TASK_SEND_INTERVAL'
    return stamp, None


async def followup_send_time(db, message, settings):
    last = await db.scalar(select(func.max(Message.sent_at)).where(
        Message.tenant_id == message.tenant_id, Message.owner_id == message.owner_id,
        Message.lead_id == message.lead_id, Message.direction == 'outbound',
        Message.status == 'accepted', ~Message.dedup_key.like('manual:%')))
    return last + timedelta(days=settings.get('followUpIntervalDays', 2)) if last else None


async def account_send_time(db, account, stamp, recipient=None, message_id=None):
    if not account.enabled or account.smtp_status != 'ok' or account.imap_status != 'ok':
        return None, 'TASK_SENDER_UNAVAILABLE'
    limit_at, limit_reason = restriction_time(await restrictions(db, account, recipient, message_id), stamp)
    if limit_at is None:
        return None, limit_reason
    siblings = (await db.scalars(select(Account).where(Account.tenant_id == account.tenant_id,
        Account.owner_id == account.owner_id, Account.email == account.email))).all()
    available = max([stamp, *(row.next_send_at or stamp for row in siblings)])
    # 同地址共享平台额度，停用旧连接也不能清空已消耗的窗口。
    reason = 'ACCOUNT_SEND_INTERVAL' if available > stamp else None
    if limit_at > available:
        available, reason = limit_at, limit_reason
    for hours, limit, code in (
        (1, min(row.hourly_limit for row in siblings), 'ACCOUNT_HOURLY_LIMIT'),
        (24, min(row.daily_limit for row in siblings), 'ACCOUNT_DAILY_LIMIT'),
    ):
        release = await quota_time(db, account, stamp, hours, limit, account_ids=[row.id for row in siblings])
        if release > available:
            available, reason = release, code
    from app.services.reach_email.providers import published_daily_cap

    cap = published_daily_cap(account)
    if cap is not None and cap < account.daily_limit:
        release = await quota_time(db, account, stamp, 24, cap, account_id=account.id)
        if release > available:
            available, reason = release, 'PROVIDER_PUBLISHED_LIMIT'
    return available, reason

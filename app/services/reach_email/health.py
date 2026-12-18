"""邮件消费者心跳与到期队列积压检查，不返回邮件内容或账号信息。"""
from collections import Counter
from datetime import timedelta

from sqlalchemy import func, select

from app.services.reach_email.models import Account, Message, Task, WorkerLease, now
from app.services.reach_email.scheduling import (
    account_send_time,
    manual_reply,
    preview_queue,
    task_send_time,
)
from app.services.reach_email.send_limits import pending_due


async def overdue_count(db, query, cutoff):
    """只有在五分钟前已可领取、至今仍未处理的邮件才算积压。"""
    overdue = query.where(
        Message.direction == 'outbound',
        Message.status.in_(('queued', 'retryable')),
        Message.due_at < cutoff,
    )
    pending = overdue.where(
        pending_due(Message, Message.due_at, Message.to_email) < cutoff,
    ).with_only_columns(
        Message.tenant_id, Message.owner_id, Message.task_id, Message.account_id,
        manual_reply().label('manual'),
    ).subquery()
    groups = (await db.execute(select(*pending.c, func.count()).group_by(*pending.c))).all()
    tasks = {}
    by_account = Counter()
    # 到期恰好五分钟仍在宽限期内，任务和邮箱都要在分界点之前放行。
    before = cutoff - timedelta(microseconds=1)
    count = 0
    for tenant, owner, task_id, account_id, manual, size in groups:
        if task_id and not manual:
            key = tenant, owner, task_id
            if key not in tasks:
                task = await db.scalar(select(Task).where(
                    Task.id == task_id, Task.tenant_id == tenant, Task.owner_id == owner))
                # 从告警分界点计算。分界点之后的实际尝试也会将下一次机会推迟。
                eligible = task is None or (
                    (not task.scheduled_at or task.scheduled_at < cutoff)
                    and (await task_send_time(db, task, before))[0] < cutoff
                )
                tasks[key] = task, eligible
            task, eligible = tasks[key]
            if not eligible:
                continue
            if task and not account_id:
                pool = (await db.scalars(select(Account).where(
                    Account.tenant_id == tenant, Account.owner_id == owner))).all()
                unassigned = overdue.where(Message.account_id.is_(None), ~manual_reply())
                async for _, sender, due in preview_queue(db, task, pool, unassigned):
                    if sender and due is not None and due < cutoff:
                        by_account[tenant, owner, sender] += 1
                continue
        if account_id:
            by_account[tenant, owner, account_id] += size
        else:
            # 没有关联任务的孤立队列记录仍需暴露给运维。
            count += size
    for (tenant, owner, account_id), size in by_account.items():
        account = await db.scalar(select(Account).where(
            Account.id == account_id, Account.tenant_id == tenant, Account.owner_id == owner))
        if account:
            available, _ = await account_send_time(db, account, before)
            if available is not None and available < cutoff:
                count += size
    return count


async def worker_health(db, message_query=None):
    stamp = now()
    lease = await db.get(WorkerLease, 'email', populate_existing=True)
    online = bool(lease and lease.expires_at > stamp)
    query = message_query if message_query is not None else select(Message)
    count = await overdue_count(db, query, stamp - timedelta(minutes=5))
    return {'workerOnline': online, 'overdueCount': count,
            'status': 'offline' if not online else 'backlog' if count else 'ok'}


async def main():
    import json

    from app.core.database import async_db_session, async_engine

    try:
        async with async_db_session() as db:
            result = await worker_health(db)
        print(json.dumps(result), flush=True)
        return 0 if result['status'] == 'ok' else 1
    finally:
        await async_engine.dispose()


if __name__ == '__main__':
    import asyncio
    raise SystemExit(asyncio.run(main()))

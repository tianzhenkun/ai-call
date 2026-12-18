"""发件调度只使用隔离数据库和模拟的邮件服务。"""
import asyncio
import json
from collections import Counter
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from unittest.mock import AsyncMock, patch

import pytest
from cryptography.fernet import Fernet
from sqlalchemy import delete, select, update
from test_worker import setup

from app.services.reach_email.health import worker_health
from app.services.reach_email.models import (
    Account,
    Attempt,
    Import,
    Lead,
    Message,
    SendRestriction,
    Task,
    WorkerLease,
    now,
)
from app.services.reach_email.schema import SettingsInput, StartInput
from app.services.reach_email.send_limits import restriction_keys
from app.services.reach_email.service import EmailService


async def prepare_campaign(db, task_settings, weights):
    service = EmailService(db, 't', 'o', Fernet.generate_key().decode())
    pool = [{'accountId': chr(97 + i), 'weight': weight} for i, weight in enumerate(weights)]
    await db.execute(delete(Message))
    (await db.get(Account, 'a')).interval_seconds = 60
    for item in pool[1:]:
        key = item['accountId']
        db.add(Account(id=key, tenant_id='t', owner_id='o', name=key,
                       email=f'{key}@example.com', config='{}', secret='example',
                       smtp_status='ok', imap_status='ok'))
    task = await db.get(Task, 't')
    task.status, task.daily_limit, task.recipient_count = 'unstarted', 300, 244
    task.settings = json.dumps({**task_settings, 'dailyLimit': 300, 'senderAccounts': pool})
    task.content = '{"subject":"hello","html":"hello"}'
    db.add(Import(id='i', tenant_id='t', owner_id='o', filename='test.xlsx', report='{"columns":[]}'))
    for i in range(243):
        service.add(Lead, task_id='t', email=f'user{i}@example.com', values='{}')
    await db.flush()
    return service, task


@pytest.fixture
def clock(monkeypatch):
    start = now()
    stamp = start

    def advance(seconds):
        nonlocal stamp
        stamp = start + timedelta(seconds=seconds)
        return stamp

    for module in ('service', 'worker', 'health'):
        monkeypatch.setattr(f'app.services.reach_email.{module}.now', lambda: stamp)
    return advance


def test_244_recipients_complete_at_300_per_day_without_backlog(task_settings, clock):
    async def check():
        async with setup() as (worker, sessions):
            worker.sync_account = AsyncMock()
            async with sessions() as db, db.begin():
                service, task = await prepare_campaign(db, task_settings, [1] * 12)
                await service.start('t', StartInput(version=task.version, requestId='full-run'))
                predicted = (await service.task_result(task))['estimatedInitialFinishAt']
            with patch('app.services.reach_email.worker.transport.send_message',
                       return_value={'status': 'accepted'}) as smtp:
                for index in range(244):
                    clock(288 * index)
                    assert await worker.acquire()  # 模拟各时间点持续续租的消费者
                    async with sessions() as db:
                        assert (await worker_health(db))['status'] == 'ok'
                    await worker.run_once()
                    assert smtp.call_count == index + 1
            async with sessions() as db:
                attempts = (await db.scalars(select(Attempt).order_by(Attempt.created_at))).all()
                assert len({a.message_id for a in attempts}) == 244
                assert {a.status for a in attempts} == {'accepted'}
                assert sorted(Counter(a.account_id for a in attempts).values()) == [20] * 8 + [21] * 4
                assert all(b.created_at - a.created_at == timedelta(seconds=288)
                           for a, b in pairwise(attempts))
                assert attempts[-1].created_at.replace(tzinfo=UTC).isoformat() == predicted
                view = await EmailService(db, 't', 'o', '').task_result(await db.get(Task, 't'))
                assert view['status'] == 'ended'
                assert (view['initialAcceptedCount'], view['initialPendingCount']) == (244, 0)
    asyncio.run(check())


def test_limited_first_sender_does_not_hide_later_slots(task_settings, clock):
    async def check():
        async with setup() as (worker, sessions):
            async with sessions() as db, db.begin():
                service, task = await prepare_campaign(db, task_settings, [1] * 12)
                await service.start('t', StartInput(version=task.version, requestId='partial'))
                (await db.get(Account, 'l')).next_send_at = clock(0) + timedelta(hours=1)
                (await db.get(WorkerLease, 'email')).expires_at = clock(0) + timedelta(hours=2)
                await db.flush()
                view = await service.task_result(task)
                assert view['nextSendAt'] == (clock(0) + timedelta(seconds=288)).replace(tzinfo=UTC).isoformat()
                clock(588)  # 第二个时隙刚好到期五分钟
                assert (await worker_health(db))['overdueCount'] == 0
                clock(589)
                assert (await worker_health(db))['overdueCount'] == 1
                stamp = clock(900)
                assert (await worker_health(db))['overdueCount'] == 2
                assert (await service.task_result(task))['nextSendAt'] == stamp.replace(tzinfo=UTC).isoformat()
                assert task.sender_allocation_state == '{}'
                assert not await db.scalar(select(Message.id).where(Message.account_id.is_not(None)))
                assert not await db.scalar(select(Lead.id).where(Lead.account_id.is_not(None)))
            worker.sync_account = AsyncMock()
            with patch('app.services.reach_email.worker.transport.send_message',
                       return_value={'status': 'accepted'}) as smtp:
                await worker.run_once()
                assert smtp.call_count == 1
            async with sessions() as db:
                assert await db.scalar(select(Attempt.account_id)) == 'k'
                assert (await worker_health(db))['overdueCount'] == 0
    asyncio.run(check())


@pytest.mark.parametrize('state', ['disabled', 'smtp', 'imap', 'missing'])
def test_unavailable_bound_or_unassigned_sender_is_not_backlog(state):
    async def check():
        async with setup() as (_, sessions):
            async with sessions() as db:
                task = await db.get(Task, 't')
                task.settings = json.dumps({'senderAccounts': [{'accountId': 'a', 'weight': 1}]})
                account = await db.get(Account, 'a')
                if state == 'missing':
                    await db.delete(account)
                elif state == 'disabled':
                    account.enabled = False
                else:
                    setattr(account, state + '_status', 'failed')
                m = await db.get(Message, 'm')
                m.due_at = now() - timedelta(hours=1)
                service = EmailService(db, 't', 'o', '')
                for account_id in ('a', None):
                    m.account_id = account_id
                    await db.flush()
                    assert (await worker_health(db))['overdueCount'] == 0
                    assert await service.send_schedule(task) == {
                        'nextSendAt': None, 'sendWaitReason': '发件邮箱不可用'}
    asyncio.run(check())


def test_preview_uses_persisted_weights_and_respects_recipient_limit(task_settings, clock):
    async def check():
        async with setup() as (worker, sessions):
            async with sessions() as db, db.begin():
                service, task = await prepare_campaign(db, task_settings, [5, 1])
                await service.start('t', StartInput(version=task.version, requestId='weighted'))
                rows = (await db.scalars(select(Message).order_by(Message.due_at).limit(9))).all()
                # 延续已消耗一次的轮转。前两封未绑定的邮件应分别分给 a 和 b。
                task.sender_allocation_state = '{"a":-1,"b":1}'
                (await db.get(Account, 'a')).next_send_at = clock(0) + timedelta(hours=1)
                rows[1].account_id = 'a'
                (await db.get(Lead, rows[1].lead_id)).account_id = 'a'
                b = await db.get(Account, 'b')
                key, target = restriction_keys(b, rows[2].to_email)['recipient']
                limit = service.add(SendRestriction, account_id='b', scope='recipient',
                    scope_key=key, target=target, failure_count=1, retry_at=None, diagnostic='{}')
                await db.flush()
                view = await service.task_result(task)
                # b 本次收件人受限，下一个轮到 b 的是第九封。
                assert view['nextSendAt'] == rows[8].due_at.replace(tzinfo=UTC).isoformat()
                assert view['estimatedInitialFinishAt'] is None
                clock(900)
                assert (await worker_health(db))['overdueCount'] == 0
                await db.delete(limit)
                await db.flush()
                assert (await worker_health(db))['overdueCount'] == 1
                assert task.sender_allocation_state == '{"a":-1,"b":1}'
            await worker.acquire()
            with patch('app.services.reach_email.worker.transport.send_message',
                       return_value={'status': 'accepted'}) as smtp:
                for row in rows[:3]:
                    await worker.send_one(row.id)
                assert smtp.call_count == 1
            async with sessions() as db:
                assert await db.scalar(select(Attempt.message_id)) == rows[2].id
                assert await db.scalar(select(Attempt.account_id)) == 'b'
    asyncio.run(check())


def test_repair_keeps_oldest_eligible_mail_when_first_sender_just_recovered(task_settings, clock):
    async def check():
        async with setup() as (worker, sessions):
            async with sessions() as db, db.begin():
                service, task = await prepare_campaign(db, task_settings, [1, 1])
                await service.start('t', StartInput(version=task.version, requestId='mixed'))
                await db.execute(update(Message).values(due_at=clock(0)))
                # b 刚解除间隔，a 已经可发十分钟。恢复排期不得抹去 a 的超时。
                (await db.get(Account, 'b')).next_send_at = clock(540)
            clock(600)
            await worker.acquire()
            await worker.recover_and_schedule()
            async with sessions() as db:
                assert (await worker_health(db))['overdueCount'] == 1
                before = (await db.scalars(select(Message.due_at).order_by(Message.due_at))).all()
            clock(900)  # 后续第一封也已到期，不能随每次恢复重复推迟。
            await worker.acquire()
            await worker.recover_and_schedule()
            async with sessions() as db:
                assert (await db.scalars(select(Message.due_at).order_by(Message.due_at))).all() == before
    asyncio.run(check())


def test_repair_retains_one_overdue_slot_until_real_progress(task_settings, clock):
    async def check():
        async with setup() as (worker, sessions):
            async with sessions() as db, db.begin():
                service, task = await prepare_campaign(db, task_settings, [1] * 12)
                await service.start('t', StartInput(version=task.version, requestId='legacy'))
                ids = (await db.scalars(select(Message.id).order_by(Message.due_at))).all()
            with patch('app.services.reach_email.worker.transport.send_message',
                       return_value={'status': 'accepted'}) as smtp:
                for i in range(6):
                    last = clock(288 * i)
                    await worker.acquire()
                    await worker.send_one(ids[i])
                first_due = last + timedelta(seconds=288)
                async with sessions() as db, db.begin():
                    await db.execute(update(Message).where(Message.id.in_(ids[6:109])).values(due_at=first_due))
                stamp = clock(288 * 6 + 301)
                await worker.acquire()
                async with sessions() as db:
                    assert (await worker_health(db))['overdueCount'] == 103
                await worker.recover_and_schedule()
                await worker.recover_and_schedule()
                async with sessions() as db:
                    assert (await worker_health(db))['overdueCount'] == 1
                    rows = (await db.scalars(select(Message).where(Message.status == 'queued')
                            .order_by(Message.due_at))).all()
                    assert rows[0].due_at == first_due
                    assert [m.due_at for m in rows[1:]] == [
                        stamp + timedelta(seconds=288 * i) for i in range(1, 238)]
                    assert smtp.call_count == 6
                await worker.send_one(rows[0].id)
                await worker.send_one(rows[1].id)
                assert smtp.call_count == 7
                async with sessions() as db:
                    assert (await worker_health(db))['overdueCount'] == 0
    asyncio.run(check())


def test_244_recipients_have_distinct_slots_and_live_initial_progress(task_settings):
    async def check():
        async with setup() as (worker, sessions):
            async with sessions() as db, db.begin():
                service, task = await prepare_campaign(db, task_settings, range(1, 13))
                settings = json.loads(task.settings)
                scheduled = now() + timedelta(hours=1)
                await service.start('t', StartInput(version=task.version, requestId='scheduled',
                    scheduledAt=scheduled.replace(tzinfo=UTC)))
                times = (await db.scalars(select(Message.due_at).order_by(Message.due_at))).all()
                assert times == [scheduled + timedelta(seconds=288 * i) for i in range(244)]
                view = await service.task_result(task)
                assert view['senderAccountReadyCount'] == 12
                assert view['initialPendingCount'] == 244 and view['initialAcceptedCount'] == 0
                assert view['sendWaitReason'] == '等待定时执行'
                assert datetime.fromisoformat(view['nextSendAt']).replace(tzinfo=None) == scheduled
                assert datetime.fromisoformat(view['estimatedInitialFinishAt']).replace(tzinfo=None) == times[-1]
                assert task.sender_allocation_state == '{}'
                await service.update_settings('t', SettingsInput(version=task.version,
                    settings={**settings, 'dailyLimit': 600}))
                times = (await db.scalars(select(Message.due_at).order_by(Message.due_at))).all()
                assert times == [scheduled + timedelta(seconds=144 * i) for i in range(244)]
                await service.transition('t', task.version, 'withdraw')
                await service.start('t', StartInput(version=task.version, requestId='immediate'))
                ids = (await db.scalars(select(Message.id).order_by(Message.due_at))).all()
                assert len(ids) == 244
            with patch('app.services.reach_email.worker.transport.send_message',
                       return_value={'status': 'accepted'}) as send:
                await worker.send_one(ids[0])
                await worker.send_one(ids[1])
                assert send.call_count == 1
            async with sessions() as db:
                service = EmailService(db, 't', 'o', '')
                assert (await db.get(Message, ids[0])).account_id == 'l'
                service.add(Message, task_id='t', lead_id='l', kind='reply', status='accepted',
                    dedup_key='manual:r', message_id='<reply>', subject='r', html='r', to_email='a@example.com')
                await db.flush()
                view = await service.task_result(await db.get(Task, 't'))
                assert view['acceptedCount'] == 2 and view['initialAcceptedCount'] == 1
                assert view['initialPendingCount'] == 243 and view['sendWaitReason'] == '等待均匀发送间隔'
                assert view['estimatedInitialFinishAt'] > view['nextSendAt']
    asyncio.run(check())


def test_legacy_queue_replanned_once_keeps_binding_and_backoff():
    async def check():
        async with setup() as (worker, sessions):
            stamp = now()
            async with sessions() as db, db.begin():
                s = EmailService(db, 't', 'o', '')
                (await db.get(Task, 't')).daily_limit = 300
                first = await db.get(Message, 'm')
                first.account_id, first.due_at = 'a', stamp - timedelta(minutes=10)
                first.error_code = 'TASK_SEND_INTERVAL'
                for i in range(102):
                    s.add(Message, task_id='t', lead_id='l', dedup_key=f'initial:{i}', message_id=f'<{i}>',
                          to_email='lead@example.com', subject='a', html='a', due_at=first.due_at)
                for status, code in [('queued', 'PROVIDER_LIMIT_WAIT'), ('retryable', 'TEMPORARY')]:
                    s.add(Message, task_id='t', lead_id='l', dedup_key=code, message_id=f'<{code}>',
                          to_email='lead@example.com', subject='a', html='a', status=status,
                          error_code=code, due_at=stamp + timedelta(hours=2))
                s.add(Attempt, account_id='a', task_id='t', message_id='prior', status='accepted', created_at=stamp)
                await db.flush()
                assert (await worker_health(db, s.query(Message)))['overdueCount'] == 0
            await worker.recover_and_schedule()
            await worker.recover_and_schedule()
            async with sessions() as db:
                times = (await db.scalars(select(Message.due_at).where(
                    Message.dedup_key.like('initial:%')).order_by(Message.due_at))).all()
                assert times == [stamp + timedelta(seconds=288 * i) for i in range(1, 104)]
                assert (await db.get(Message, 'm')).account_id == 'a'
                others = (await db.scalars(select(Message).where(~Message.dedup_key.like('initial:%')))).all()
                assert len(others) == 2 and all(m.due_at == stamp + timedelta(hours=2) for m in others)
    asyncio.run(check())


def test_alert_after_five_minutes_of_eligibility_and_manual_reply_is_independent():
    async def check():
        async with setup() as (_, sessions):
            async with sessions() as db:
                stamp = now()
                s = EmailService(db, 't', 'o', '')
                task = await db.get(Task, 't')
                task.daily_limit = 300
                task.settings = json.dumps({'senderAccounts': [{'accountId': 'a', 'weight': 1}]})
                m = await db.get(Message, 'm')
                m.due_at, m.account_id = stamp - timedelta(hours=1), 'a'
                attempt = s.add(Attempt, task_id='t', account_id='a', message_id='previous',
                                status='accepted', created_at=stamp - timedelta(minutes=7))
                await db.flush()
                assert (await worker_health(db))['status'] == 'ok'
                m.kind, m.dedup_key = 'reply', 'manual:reply'
                await db.flush()
                assert (await worker_health(db))['overdueCount'] == 1
                m.kind, m.dedup_key = 'initial', 'initial:l'
                attempt.created_at = stamp - timedelta(minutes=11)
                await db.flush()
                assert (await worker_health(db))['status'] == 'backlog'
                account = await db.get(Account, 'a')
                account.next_send_at = stamp + timedelta(minutes=8)
                await db.flush()
                assert (await worker_health(db))['overdueCount'] == 0
                m.account_id = None
                await db.flush()
                assert (await worker_health(db))['overdueCount'] == 0
                assert (await s.task_result(task))['sendWaitReason'] == '等待邮箱发送间隔'
                m.account_id = 'a'
                account.enabled = False
                await db.flush()
                view = await s.task_result(task)
                assert view['sendWaitReason'] == '发件邮箱不可用'
                assert view['nextSendAt'] is None and view['estimatedInitialFinishAt'] is None
    asyncio.run(check())

import asyncio

import aiosqlite
import pytest
from pydantic import BaseModel, ValidationError
from aiotasks import *

pytestmark = pytest.mark.asyncio


class Payload(BaseModel):
    value: int


async def rows(path, table='events'):
    async with aiosqlite.connect(path) as db:
        async with db.execute(f'SELECT id, attempts, error FROM {table} ORDER BY id') as cursor:
            return await cursor.fetchall()


async def test_restart_and_success(tmp_path):
    path = str(tmp_path / 'events.db')
    q = TaskQueue(db_path=path)
    seen = []

    @q.on('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        seen.append(value)

    for value in (1, 2):
        await q.start()
        await connect(q)('work', {'value': value})
        await asyncio.wait_for(q.stop(), 5)
        assert not await rows(path)
    assert seen == [1, 2]


async def test_retry_success(tmp_path):
    path = str(tmp_path / 'events.db')
    q = TaskQueue(db_path=path)
    attempts = 0

    @q.on('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise RuntimeError('temporary')
        assert (await rows(path))[0][1:] == (2, 'temporary')

    await q.start()
    await q.publish('work', {'value': 1})
    await asyncio.wait_for(q.stop(), 5)
    assert attempts == 3
    assert not await rows(path)
    assert not await rows(path, 'dead_letters')


async def test_exhausted_metadata_and_concurrent_deadletters(tmp_path):
    path = str(tmp_path / 'events.db')
    q = TaskQueue(db_path=path, max_concurrent_events=4)
    attempts = {}

    @q.on('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        attempts[value] = attempts.get(value, 0) + 1
        raise RuntimeError(f'failure {attempts[value]}')

    await q.start()
    ids = await asyncio.gather(*(q.publish('work', {'value': i}) for i in range(8)))
    await asyncio.wait_for(q.stop(), 15)
    assert not await rows(path)
    assert await rows(path, 'dead_letters') == [(i, 3, 'failure 3') for i in sorted(ids)]


async def test_timeout_retried(tmp_path):
    path = str(tmp_path / 'events.db')
    q = TaskQueue(db_path=path, handler_timeout_seconds=.02)
    count = 0

    @q.on('work', Payload, RetryPolicy(delay_seconds=.03))
    async def work(value):
        nonlocal count
        count += 1
        await asyncio.sleep(1)

    await q.start()
    await q.publish('work', {'value': 1})
    await asyncio.wait_for(q.stop(), 5)
    assert count == 3
    assert not await rows(path)
    assert (await rows(path, 'dead_letters'))[0][1] == 3


async def test_recovery_and_invalid_events(tmp_path):
    path = str(tmp_path / 'events.db')
    log = EventLog(path)
    await log.start()
    await log.write('valid', 'work', '{"value": 4}')
    await log.write('invalid', 'work', '{}')
    await log.write('unknown', 'missing', '{}')
    await log.stop()
    q = TaskQueue(db_path=path, maxsize=1, max_concurrent_events=1)
    seen = []

    @q.on('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        seen.append(value)

    await asyncio.wait_for(q.start(), 5)
    with pytest.raises(ValidationError):
        await q.publish('work', {})
    await asyncio.wait_for(q.stop(), 5)
    assert seen == [4]
    assert not await rows(path)
    assert [r[0] for r in await rows(path, 'dead_letters')] == ['invalid', 'unknown']


async def test_deadletter_rollback_preserves_event(tmp_path):
    path = str(tmp_path / 'events.db')
    log = EventLog(path)
    await log.start()
    try:
        await log.write('a', 'work', '{}')
        async with aiosqlite.connect(path, isolation_level=None) as db:
            await db.execute("CREATE TRIGGER fail_delete BEFORE DELETE ON events WHEN OLD.id = 'a' BEGIN SELECT RAISE(ABORT, 'forced failure'); END")
        with pytest.raises(aiosqlite.IntegrityError):
            await log.write_to_deadletter('a')
        assert (await rows(path))[0][0] == 'a'
        assert not await rows(path, 'dead_letters')
        await log.write('b', 'work', '{}')
        assert len(await rows(path)) == 2
    finally:
        await log.stop()


async def test_backpressure_and_drain(tmp_path):
    path = str(tmp_path / 'events.db')
    q = TaskQueue(db_path=path, maxsize=1, max_concurrent_events=1,
                  admission_timeout_seconds=.05)
    entered = asyncio.Event()
    release = asyncio.Event()
    seen = []

    @q.on('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        entered.set()
        await release.wait()
        seen.append(value)

    await q.start()
    try:
        await q.publish('work', {'value': 1})
        await asyncio.wait_for(entered.wait(), 2)
        await q.publish('work', {'value': 2})
        with pytest.raises(TimeoutError):
            await q.publish('work', {'value': 3})
        assert len(await rows(path)) == 2
    finally:
        release.set()
        await asyncio.wait_for(q.stop(), 5)
    assert seen == [1, 2]
    assert not await rows(path)


async def test_startup_failure_and_restart(tmp_path):
    q = TaskQueue(db_path=str(tmp_path / 'events.db'))
    @q.on_startup
    async def startup():
        raise RuntimeError('startup failed')
    with pytest.raises(RuntimeError, match='startup failed'):
        await q.start()
    @q.on_startup
    async def startup_ok():
        return None
    await q.start()
    await q.stop()

import asyncio

import aiosqlite
import pytest
from pydantic import BaseModel, ValidationError
from aiotasks import *
from conftest import open_log
from aiotasks.job_log import SqliteJobLog

pytestmark = pytest.mark.asyncio


class Payload(BaseModel):
    value: int


async def rows(path, table='jobs'):
    async with aiosqlite.connect(path) as db:
        async with db.execute(f'SELECT id, attempts, error FROM {table} ORDER BY id') as cursor:
            return await cursor.fetchall()


async def test_restart_and_success(tmp_path):
    path = str(tmp_path / 'jobs.db')
    q = TaskQueue(job_log=await open_log(path))
    seen = []

    @q.job('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        seen.append(value)

    for value in (1, 2):
        await q.start()
        await create_producer(q)('work', {'value': value})
        await asyncio.wait_for(q.stop(), 5)
        assert not await rows(path)
    assert seen == [1, 2]


async def test_retry_success(tmp_path):
    path = str(tmp_path / 'jobs.db')
    q = TaskQueue(job_log=await open_log(path))
    attempts = 0

    @q.job('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise RuntimeError('temporary')
        assert (await rows(path))[0][1:] == (2, 'temporary')

    await q.start()
    await q.enqueue('work', {'value': 1})
    await asyncio.wait_for(q.stop(), 5)
    assert attempts == 3
    assert not await rows(path)
    assert not await rows(path, 'dead_letters')


async def test_exhausted_metadata_and_concurrent_deadletters(tmp_path):
    path = str(tmp_path / 'jobs.db')
    q = TaskQueue(job_log=await open_log(path), max_concurrent_jobs=4)
    attempts = {}

    @q.job('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        attempts[value] = attempts.get(value, 0) + 1
        raise RuntimeError(f'failure {attempts[value]}')

    await q.start()
    ids = await asyncio.gather(*(q.enqueue('work', {'value': i}) for i in range(8)))
    await asyncio.wait_for(q.stop(), 15)
    assert not await rows(path)
    assert await rows(path, 'dead_letters') == [(i, 3, 'failure 3') for i in sorted(ids)]


async def test_timeout_retried(tmp_path):
    path = str(tmp_path / 'jobs.db')
    q = TaskQueue(job_log=await open_log(path), job_timeout_seconds=.02)
    count = 0

    @q.job('work', Payload, RetryPolicy(delay_seconds=.03))
    async def work(value):
        nonlocal count
        count += 1
        await asyncio.sleep(1)

    await q.start()
    await q.enqueue('work', {'value': 1})
    await asyncio.wait_for(q.stop(), 5)
    assert count == 3
    assert not await rows(path)
    assert (await rows(path, 'dead_letters'))[0][1] == 3


async def test_recovery_and_invalid_jobs(tmp_path):
    path = str(tmp_path / 'jobs.db')
    log = SqliteJobLog(path)
    await log.start()
    await log.write('valid', 'work', '{"value": 4}')
    await log.write('invalid', 'work', '{}')
    await log.write('unknown', 'missing', '{}')
    await log.stop()
    q = TaskQueue(job_log=await open_log(path), maxsize=1, max_concurrent_jobs=1)
    seen = []

    @q.job('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        seen.append(value)

    await asyncio.wait_for(q.start(), 5)
    with pytest.raises(ValidationError):
        await q.enqueue('work', {})
    await asyncio.wait_for(q.stop(), 5)
    assert seen == [4]
    assert not await rows(path)
    assert [r[0] for r in await rows(path, 'dead_letters')] == ['invalid', 'unknown']


async def test_deadletter_rollback_preserves_job(tmp_path):
    path = str(tmp_path / 'jobs.db')
    log = SqliteJobLog(path)
    await log.start()
    try:
        await log.write('a', 'work', '{}')
        async with aiosqlite.connect(path, isolation_level=None) as db:
            await db.execute("CREATE TRIGGER fail_delete BEFORE DELETE ON jobs WHEN OLD.id = 'a' BEGIN SELECT RAISE(ABORT, 'forced failure'); END")
        with pytest.raises(aiosqlite.IntegrityError):
            await log.write_to_deadletter('a')
        assert (await rows(path))[0][0] == 'a'
        assert not await rows(path, 'dead_letters')
        await log.write('b', 'work', '{}')
        assert len(await rows(path)) == 2
    finally:
        await log.stop()


async def test_backpressure_and_drain(tmp_path):
    path = str(tmp_path / 'jobs.db')
    q = TaskQueue(job_log=await open_log(path), maxsize=1, max_concurrent_jobs=1,
                  admission_timeout_seconds=.05)
    entered = asyncio.Event()
    release = asyncio.Event()
    seen = []

    @q.job('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        entered.set()
        await release.wait()
        seen.append(value)

    await q.start()
    try:
        await q.enqueue('work', {'value': 1})
        await asyncio.wait_for(entered.wait(), 2)
        await q.enqueue('work', {'value': 2})
        with pytest.raises(TimeoutError):
            await q.enqueue('work', {'value': 3})
        assert len(await rows(path)) == 2
    finally:
        release.set()
        await asyncio.wait_for(q.stop(), 5)
    assert seen == [1, 2]
    assert not await rows(path)


async def test_startup_failure_and_restart(tmp_path):
    q = TaskQueue(job_log=await open_log(str(tmp_path / 'jobs.db')))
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


# --- Injected job log -------------------------------------------------


async def test_queue_starts_on_an_unstarted_log(tmp_path):
    q = TaskQueue(job_log=SqliteJobLog(str(tmp_path / 'jobs.db')))
    with pytest.raises(RuntimeError):
        await q.start()
    assert not q.running, (
        'The queue started on a log with no connection. The first enqueue '
        'fails deep inside the log, far from the real mistake.'
    )


async def test_queue_stop_closes_the_callers_log(tmp_path):
    log = await open_log(str(tmp_path / 'jobs.db'))
    q = TaskQueue(job_log=log)
    await q.start()
    await asyncio.wait_for(q.stop(), 5)
    assert log.running, (
        'Stopping the queue closed a log the caller owns. The caller can no longer '
        'use the log, and its own stop() closes a log that is already closed.'
    )


class FailingRecovery:
    """Delegates to a real log. recover() raises after some rows while fail_after is set."""

    def __init__(self, log, fail_after):
        self._log = log
        self.fail_after = fail_after

    def __getattr__(self, name):
        return getattr(self._log, name)

    async def recover(self):
        count = 0
        async for row in self._log.recover():
            if count == self.fail_after:
                raise RuntimeError('recovery failed')
            count += 1
            yield row


async def test_failed_start_leaks_queue_slots(tmp_path):
    path = str(tmp_path / 'jobs.db')
    log = await open_log(path)
    for i in range(4):
        await log.write(f'job-{i}', 'work', '{"value": %d}' % i)

    job_log = FailingRecovery(log, fail_after=3)
    q = TaskQueue(job_log=job_log, maxsize=2, max_concurrent_jobs=1)
    hold = True
    seen = []

    @q.job('work', Payload, RetryPolicy(delay_seconds=0))
    async def work(value):
        if hold:
            await asyncio.Event().wait()  # keep the only worker busy
        seen.append(value)

    # Recovery fills both slots, then fails. The queued rows are discarded.
    with pytest.raises(RuntimeError, match='recovery failed'):
        await asyncio.wait_for(q.start(), 5)

    # start() shields itself, so a timeout can not stop a blocked restart.
    # Check the slots first, so a leak fails the test instead of hanging it.
    assert not q._queue_slots.locked(), (
        'The failed start discarded queued rows without freeing their slots. '
        'The restart has no slots left, so recovery blocks and start() never returns.'
    )

    hold = False
    job_log.fail_after = None
    await asyncio.wait_for(q.start(), 5)
    await asyncio.wait_for(q.stop(), 5)
    assert sorted(seen) == [0, 1, 2, 3], 'Some recovered jobs never ran after the restart.'

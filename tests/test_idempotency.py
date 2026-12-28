import asyncio

import aiosqlite
import pytest
from pydantic import BaseModel, ValidationError

from aiotasks import RetryPolicy, TaskQueue, create_producer
from conftest import open_log
from aiotasks.job_log import SqliteJobLog

pytestmark = pytest.mark.asyncio

LIMIT = 5


class Payload(BaseModel):
    value: int


async def select(path, sql, params=()):
    async with aiosqlite.connect(path) as db:
        async with db.execute(sql, params) as cursor:
            return await cursor.fetchall()


async def job_ids(path):
    return [row[0] for row in await select(path, 'SELECT id FROM jobs')]


async def keys(path):
    return [row[0] for row in await select(path, 'SELECT key FROM idempotency_keys')]


async def wait_until(check, limit=LIMIT):
    async def poll():
        while not await check():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), limit)


class Worker:
    """A job handler whose behavior each test controls."""

    def __init__(self):
        self.fail = False
        self.seen = []
        self.gate: asyncio.Event | None = None
        self.entered = asyncio.Event()

    async def __call__(self, value):
        self.entered.set()
        if self.gate is not None:
            await self.gate.wait()
        if self.fail:
            raise ValueError('boom')
        self.seen.append(value)


async def make_queue(path, worker, **options):
    queue = TaskQueue(job_log=await open_log(path), **options)
    queue.job(
        'work',
        Payload,
        RetryPolicy(max_retries=1, delay_seconds=0),
    )(worker)
    return queue


# --- Duplicates never run ---------------------------------------------


async def test_duplicate_key_runs_job_twice(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        first = await queue.enqueue('work', {'value': 1}, idempotency_key='42')
        second = await queue.enqueue('work', {'value': 1}, idempotency_key='42')
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [1], (
        'A poller retrying after a crash ran the same outbox row twice. '
        'Customers get two emails or two charges.'
    )
    assert second == first, (
        f'The duplicate returned {second!r}, not the original id {first!r}. '
        'Callers store an id for a job that does not exist.'
    )


async def test_duplicate_after_success_runs_again(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        first = await queue.enqueue('work', {'value': 1}, idempotency_key='42')

        async def finished():
            return not await job_ids(path)

        await wait_until(finished)
        second = await queue.enqueue('work', {'value': 1}, idempotency_key='42')
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [1], (
        'A duplicate that arrived after the first job finished ran again. '
        'The key only protects jobs that are still pending, which is the case that matters least.'
    )
    assert second == first


async def test_duplicate_after_restart_runs_again(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)

    await queue.start()
    first = await queue.enqueue('work', {'value': 1}, idempotency_key='42')
    await asyncio.wait_for(queue.stop(), LIMIT)

    await queue.start()
    try:
        second = await queue.enqueue('work', {'value': 1}, idempotency_key='42')
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [1], (
        'Keys did not survive a restart. The crash-then-restart case the keys exist for '
        'still runs the job twice.'
    )
    assert second == first


async def test_duplicate_of_dead_letter_runs_again(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    worker.fail = True
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        first = await queue.enqueue('work', {'value': 1}, idempotency_key='42')

        async def is_dead():
            rows = await select(path, 'SELECT id FROM dead_letters')
            return [row[0] for row in rows] == [first]

        await wait_until(is_dead)
        worker.fail = False
        second = await queue.enqueue('work', {'value': 1}, idempotency_key='42')
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [], (
        'A duplicate of a dead-lettered job ran as a new job. Replay is the way back for '
        'dead letters; a retrying poller must not bypass it.'
    )
    assert second == first


async def test_concurrent_duplicates_run_job_more_than_once(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        results = await asyncio.gather(
            *(
                queue.enqueue('work', {'value': 1}, idempotency_key='42')
                for _ in range(5)
            )
        )
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [1], (
        f'Five pollers racing on one key ran the job {len(worker.seen)} times.'
    )
    assert len(set(results)) == 1, (
        f'Racing duplicates got {len(set(results))} different ids for one job.'
    )


async def test_producer_drops_the_key(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    enqueue = create_producer(queue)
    await queue.start()
    try:
        first = await enqueue('work', {'value': 1}, idempotency_key='42')
        second = await enqueue('work', {'value': 1}, idempotency_key='42')
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [1] and second == first, (
        'The producer function lost the key. The outbox poller, its main user, gets no protection.'
    )


# --- Keys do not change unkeyed behavior --------------------------------


async def test_unkeyed_jobs_are_deduplicated(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        first = await queue.enqueue('work', {'value': 1})
        second = await queue.enqueue('work', {'value': 1})
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [1, 1], (
        'Two jobs without keys were merged. Users who never asked for deduplication lose work.'
    )
    assert first != second
    assert await keys(path) == [], 'An unkeyed enqueue wrote a key row.'


async def test_different_keys_are_deduplicated(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        await queue.enqueue('work', {'value': 1}, idempotency_key='a')
        await queue.enqueue('work', {'value': 2}, idempotency_key='b')
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert sorted(worker.seen) == [1, 2], 'Jobs with different keys were treated as duplicates.'


async def test_invalid_payload_burns_the_key(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        with pytest.raises(ValidationError):
            await queue.enqueue('work', {}, idempotency_key='42')
        await queue.enqueue('work', {'value': 1}, idempotency_key='42')
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [1], (
        'A rejected payload still claimed its key. The fixed retry is silently ignored '
        'for the next 24 hours.'
    )


# --- Atomicity and capacity -------------------------------------------


async def test_failed_job_insert_leaves_an_orphan_key(tmp_path):
    path = str(tmp_path / 'jobs.db')
    log = SqliteJobLog(path)
    await log.start()
    try:
        async with aiosqlite.connect(path, isolation_level=None) as db:
            await db.execute(
                "CREATE TRIGGER fail_insert BEFORE INSERT ON jobs "
                "BEGIN SELECT RAISE(ABORT, 'forced failure'); END"
            )
        with pytest.raises(aiosqlite.IntegrityError):
            await log.write('a', 'work', '{}', '42')

        assert await keys(path) == [], (
            'The job insert failed but its key was kept. Every retry with this key now returns '
            'an id for a job that was never stored, and the work never runs.'
        )

        async with aiosqlite.connect(path, isolation_level=None) as db:
            await db.execute('DROP TRIGGER fail_insert')
        assert await log.write('b', 'work', '{}', '42') == 'b'
    finally:
        await log.stop()


async def test_duplicates_leak_queue_slots(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(
        path,
        worker,
        maxsize=1,
        max_concurrent_jobs=1,
        admission_timeout_seconds=0.05,
    )
    await queue.start()
    try:
        await queue.enqueue('work', {'value': 0}, idempotency_key='42')
        for _ in range(3):
            await queue.enqueue('work', {'value': 0}, idempotency_key='42')

        worker.gate = asyncio.Event()
        worker.entered.clear()
        await queue.enqueue('work', {'value': 1})
        await asyncio.wait_for(worker.entered.wait(), LIMIT)
        await queue.enqueue('work', {'value': 2})

        try:
            await queue.enqueue('work', {'value': 3})
        except TimeoutError:
            pass
        else:
            pytest.fail(
                'Duplicates released slots they never kept. The queue now holds more '
                'jobs than maxsize, so backpressure is broken.'
            )
    except TimeoutError:
        pytest.fail(
            'Duplicates kept slots they never used. After a few retries, the queue '
            'rejects new jobs as full.'
        )
    finally:
        if worker.gate is not None:
            worker.gate.set()
        await asyncio.wait_for(queue.stop(), LIMIT)


async def test_duplicate_times_out_on_a_full_queue(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(
        path,
        worker,
        maxsize=1,
        max_concurrent_jobs=1,
        admission_timeout_seconds=0.05,
    )
    await queue.start()
    try:
        first = await queue.enqueue('work', {'value': 0}, idempotency_key='42')

        async def finished():
            return not await job_ids(path)

        await wait_until(finished)

        worker.gate = asyncio.Event()
        worker.entered.clear()
        await queue.enqueue('work', {'value': 1})
        await asyncio.wait_for(worker.entered.wait(), LIMIT)
        await queue.enqueue('work', {'value': 2})

        try:
            second = await queue.enqueue('work', {'value': 0}, idempotency_key='42')
        except TimeoutError:
            pytest.fail(
                'A duplicate of a finished job timed out because the queue was full. '
                'It needs no slot, but it waits for one. Under load, the poller sees '
                'errors for work that is already done, and it retries forever.'
            )
        assert second == first
    finally:
        if worker.gate is not None:
            worker.gate.set()
        await asyncio.wait_for(queue.stop(), LIMIT)


# --- TTL and cleanup --------------------------------------------------


@pytest.mark.parametrize('ttl', [0, -1])
async def test_non_positive_ttl_is_accepted(tmp_path, ttl):
    with pytest.raises(ValueError):
        TaskQueue(job_log=await open_log(str(tmp_path / 'jobs.db')), idempotency_key_ttl=ttl)


async def test_default_ttl_is_shorter_than_a_day(tmp_path):
    queue = TaskQueue(job_log=await open_log(str(tmp_path / 'jobs.db')))
    assert queue._idempotency_key_ttl >= 24 * 60 * 60, (
        'The default key lifetime is shorter than a day. A worker that is down for a few hours '
        'comes back to expired keys and runs every unmarked outbox row again.'
    )


async def test_cleanup_deletes_fresh_keys(tmp_path):
    path = str(tmp_path / 'jobs.db')
    log = SqliteJobLog(path)
    await log.start()
    try:
        await log.write('a', 'work', '{}', 'old')
        await log.write('b', 'work', '{}', 'new')
        async with aiosqlite.connect(path, isolation_level=None) as db:
            await db.execute(
                "UPDATE idempotency_keys SET created_at = created_at - 100 WHERE key = 'old'"
            )

        await log.cleanup_expired_keys(50)

        assert await keys(path) == ['new'], (
            'Cleanup removed the wrong keys. Fresh keys gone means duplicates run; '
            'old keys kept means the table grows forever.'
        )
    finally:
        await log.stop()


async def test_expired_key_still_blocks_new_jobs(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker, idempotency_key_ttl=0.05)
    await queue.start()
    try:
        first = await queue.enqueue('work', {'value': 1}, idempotency_key='42')

        async def expired():
            return not await keys(path)

        await wait_until(expired)
        second = await queue.enqueue('work', {'value': 2}, idempotency_key='42')
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert second != first, 'The cleanup loop never removed the expired key.'
    assert sorted(worker.seen) == [1, 2], (
        'A key past its TTL still blocked a new job. Callers cannot reuse keys, '
        'and the table never shrinks.'
    )


async def test_one_cleanup_failure_stops_cleanup_forever(tmp_path):
    path = str(tmp_path / 'jobs.db')
    queue = await make_queue(path, Worker(), idempotency_key_ttl=0.05)
    await queue.start()
    try:
        real_cleanup = queue._job_log.cleanup_expired_keys
        failures = 0

        async def flaky_cleanup(ttl):
            nonlocal failures
            if failures < 2:
                failures += 1
                raise RuntimeError('database is locked')
            await real_cleanup(ttl)

        queue._job_log.cleanup_expired_keys = flaky_cleanup
        await queue.enqueue('work', {'value': 1}, idempotency_key='42')

        async def expired():
            return not await keys(path)

        await wait_until(expired)
    except TimeoutError:
        pytest.fail(
            'A single failed cleanup ended the cleanup loop. The key table grows without limit, '
            'and no log says so.'
        )
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)


async def test_failing_cleanup_retries_without_sleeping(tmp_path):
    path = str(tmp_path / 'jobs.db')
    queue = await make_queue(path, Worker(), idempotency_key_ttl=0.1)
    await queue.start()
    calls = 0
    try:
        async def broken_cleanup(ttl):
            nonlocal calls
            calls += 1
            raise RuntimeError('database is locked')

        queue._job_log.cleanup_expired_keys = broken_cleanup
        await asyncio.sleep(0.35)
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert calls <= 6, (
        f'A failing cleanup ran {calls} times in 0.35 seconds with a 0.1-second interval. '
        'It retries without sleeping and floods the logs while the database is locked.'
    )


async def test_stop_leaves_cleanup_running(tmp_path):
    path = str(tmp_path / 'jobs.db')
    queue = await make_queue(path, Worker(), idempotency_key_ttl=0.02)
    calls = 0

    await queue.start()
    real_cleanup = queue._job_log.cleanup_expired_keys

    async def counting_cleanup(ttl):
        nonlocal calls
        calls += 1
        await real_cleanup(ttl)

    queue._job_log.cleanup_expired_keys = counting_cleanup
    await asyncio.sleep(0.1)
    await asyncio.wait_for(queue.stop(), LIMIT)

    after_stop = calls
    await asyncio.sleep(0.1)

    assert calls == after_stop, (
        'The cleanup loop kept running after stop(). It touches a closed job log, and '
        'every restart adds another loop.'
    )

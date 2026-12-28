import asyncio

import aiosqlite
import pytest
from pydantic import BaseModel

from aiotasks import RetryPolicy, TaskQueue
from conftest import open_log
from aiotasks.job_log import SqliteJobLog

pytestmark = pytest.mark.asyncio

LIMIT = 5


class Payload(BaseModel):
    value: int


async def rows(path, table='jobs'):
    async with aiosqlite.connect(path) as db:
        async with db.execute(
            f'SELECT id, attempts, error FROM {table} ORDER BY id'
        ) as cursor:
            return await cursor.fetchall()


async def ids(path, table):
    return [row[0] for row in await rows(path, table)]


async def wait_until(check, limit=LIMIT):
    async def poll():
        while not await check():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), limit)


class Worker:
    """A job handler whose behavior each test controls."""

    def __init__(self):
        self.fail = True
        self.calls = 0
        self.seen = []
        self.gate: asyncio.Event | None = None
        self.entered = asyncio.Event()

    async def __call__(self, value):
        self.calls += 1
        self.entered.set()
        if self.gate is not None:
            await self.gate.wait()
        if self.fail:
            raise ValueError(f'boom {self.calls}')
        self.seen.append(value)


async def make_queue(path, worker, retries=1, **options):
    queue = TaskQueue(job_log=await open_log(path), **options)
    queue.job(
        'work',
        Payload,
        RetryPolicy(max_retries=retries, delay_seconds=0),
    )(worker)
    return queue


async def make_dead_letter(queue, path, value=1):
    job_id = await queue.enqueue('work', {'value': value})

    async def is_dead():
        return job_id in await ids(path, 'dead_letters')

    await wait_until(is_dead)
    return job_id


# --- The basic contract ------------------------------------------------


async def test_replayed_job_never_runs(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        job_id = await make_dead_letter(queue, path, value=7)
        worker.fail = False

        await queue.replay_deadletter(job_id)
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [7], (
        'A replayed job never reached its handler with its original payload. '
        'Operators think they fixed the failure, but the work was never done.'
    )
    assert not await rows(path), (
        'A replayed job that succeeded is still in jobs. It runs again on every restart.'
    )
    assert not await rows(path, 'dead_letters'), (
        'A replayed job that succeeded is still a dead letter. Someone replays it again.'
    )


async def test_replay_returns_a_different_job_id(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        job_id = await make_dead_letter(queue, path)
        worker.fail = False

        returned = await queue.replay_deadletter(job_id)
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert returned == job_id, (
        'Replay returned a different id than the dead letter it moved. '
        'Callers cannot match the replay to the original failure in their logs.'
    )


async def test_replay_creates_a_second_job_row(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        job_id = await make_dead_letter(queue, path)
        worker.fail = False
        worker.gate = asyncio.Event()
        worker.entered.clear()

        await queue.replay_deadletter(job_id)
        await asyncio.wait_for(worker.entered.wait(), LIMIT)

        assert await ids(path, 'jobs') == [job_id], (
            'Replay wrote a new job row instead of moving the old one. '
            'The job runs twice, and the copy comes back on every restart.'
        )
    finally:
        if worker.gate is not None:
            worker.gate.set()
        await asyncio.wait_for(queue.stop(), LIMIT)


async def test_replayed_job_does_not_get_its_full_attempts_again(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker, retries=2)
    await queue.start()
    try:
        job_id = await make_dead_letter(queue, path)
        assert worker.calls == 2

        await queue.replay_deadletter(job_id)

        async def is_dead_again():
            return job_id in await ids(path, 'dead_letters')

        await wait_until(is_dead_again)
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.calls == 4, (
        'A replayed job did not get its full retry budget again. '
        f'It ran {worker.calls - 2} more time(s), not 2. The old attempts count leaked into the replay.'
    )


async def test_replay_that_fails_again_is_lost(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        job_id = await make_dead_letter(queue, path)

        await queue.replay_deadletter(job_id)

        async def is_dead_again():
            return job_id in await ids(path, 'dead_letters')

        await wait_until(is_dead_again)
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    dead = await rows(path, 'dead_letters')
    assert [row[0] for row in dead] == [job_id], (
        'A replayed job that failed again vanished instead of returning to dead letters. '
        'The work is lost with no record.'
    )
    assert dead[0][2] == 'boom 2', (
        f'The dead letter kept the old error {dead[0][2]!r}. '
        'Operators debug the first failure, not the one that happened after the replay.'
    )


# --- Ids that are not dead letters --------------------------------------


async def test_replay_of_unknown_id_does_not_raise_lookup_error(tmp_path):
    path = str(tmp_path / 'jobs.db')
    queue = await make_queue(path, Worker())
    await queue.start()
    try:
        with pytest.raises(LookupError):
            await queue.replay_deadletter('no-such-job')
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)


async def test_second_replay_of_same_id_runs_job_twice(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        job_id = await make_dead_letter(queue, path, value=3)
        worker.fail = False

        await queue.replay_deadletter(job_id)
        with pytest.raises(LookupError):
            await queue.replay_deadletter(job_id)
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [3], (
        'A double-clicked replay button ran the job twice. Customers get two emails or two charges.'
    )


async def test_concurrent_replays_of_same_id_run_job_twice(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    try:
        job_id = await make_dead_letter(queue, path, value=5)
        worker.fail = False

        results = await asyncio.gather(
            queue.replay_deadletter(job_id),
            queue.replay_deadletter(job_id),
            return_exceptions=True,
        )
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert sorted(type(r).__name__ for r in results) == ['LookupError', 'str'], (
        f'Two replays racing on one id gave {results!r}. '
        'Exactly one must win and the other must report that the id is gone.'
    )
    assert worker.seen == [5], (
        'Two operators replaying the same dead letter at once ran the job twice.'
    )


async def test_missing_id_replays_shrink_queue_capacity(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    worker.fail = False
    queue = await make_queue(path, worker, maxsize=1, admission_timeout_seconds=0.05)
    await queue.start()
    try:
        for _ in range(3):
            with pytest.raises(LookupError):
                await queue.replay_deadletter('no-such-job')

        await queue.enqueue('work', {'value': 1})
    except TimeoutError:
        pytest.fail(
            'Failed replays leaked queue slots. After a few bad ids, '
            'the queue rejects every new job as full.'
        )
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)


async def test_missing_id_replays_grow_queue_capacity(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    worker.fail = False
    queue = await make_queue(
        path,
        worker,
        maxsize=1,
        max_concurrent_jobs=1,
        admission_timeout_seconds=0.05,
    )
    await queue.start()
    try:
        for _ in range(3):
            with pytest.raises(LookupError):
                await queue.replay_deadletter('no-such-job')

        worker.gate = asyncio.Event()
        await queue.enqueue('work', {'value': 1})
        await asyncio.wait_for(worker.entered.wait(), LIMIT)
        await queue.enqueue('work', {'value': 2})

        try:
            await queue.enqueue('work', {'value': 3})
        except TimeoutError:
            pass
        else:
            pytest.fail(
                'Failed replays released more slots than they took. '
                'The queue now holds more jobs than maxsize, so backpressure is broken.'
            )
    finally:
        if worker.gate is not None:
            worker.gate.set()
        await asyncio.wait_for(queue.stop(), LIMIT)


# --- Lifecycle and capacity -------------------------------------------


async def test_replay_on_stopped_queue_moves_the_dead_letter(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    job_id = await make_dead_letter(queue, path)
    await asyncio.wait_for(queue.stop(), LIMIT)

    with pytest.raises(ValueError):
        await queue.replay_deadletter(job_id)

    assert await ids(path, 'dead_letters') == [job_id], (
        'A refused replay on a stopped queue still moved the dead letter. '
        'The caller was told it failed, but the job will run on the next start.'
    )
    assert not await rows(path), 'A refused replay left a row in jobs.'


async def test_replay_racing_stop_loses_the_job(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    job_id = await make_dead_letter(queue, path, value=9)
    worker.fail = False

    replay = asyncio.create_task(queue.replay_deadletter(job_id))
    await asyncio.sleep(0)
    await asyncio.wait_for(queue.stop(), LIMIT)

    assert replay.done() and replay.result() == job_id, (
        'stop() returned while a replay was still running. Shutdown is not waiting for replays.'
    )
    assert worker.seen == [9], (
        'A replay that started before stop() never ran. The job is stuck in jobs until the next restart.'
    )
    assert not await rows(path), 'A replayed job is left in jobs after a clean stop.'


async def test_replay_timeout_on_full_queue_moves_the_row_anyway(tmp_path):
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
        job_id = await make_dead_letter(queue, path)
        worker.fail = False
        worker.gate = asyncio.Event()
        worker.entered.clear()

        await queue.enqueue('work', {'value': 1})
        await asyncio.wait_for(worker.entered.wait(), LIMIT)
        await queue.enqueue('work', {'value': 2})

        with pytest.raises(TimeoutError):
            await queue.replay_deadletter(job_id)

        assert await ids(path, 'dead_letters') == [job_id], (
            'A replay that timed out on a full queue still moved the dead letter. '
            'The job sits in jobs, not queued, until the next restart.'
        )
        assert job_id not in await ids(path, 'jobs'), (
            'A timed-out replay left its row in jobs.'
        )
    finally:
        if worker.gate is not None:
            worker.gate.set()
        await asyncio.wait_for(queue.stop(), LIMIT)


async def test_cancelled_caller_aborts_the_replay(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(
        path,
        worker,
        maxsize=1,
        max_concurrent_jobs=1,
        admission_timeout_seconds=LIMIT,
    )
    await queue.start()
    try:
        job_id = await make_dead_letter(queue, path, value=99)
        worker.fail = False
        worker.gate = asyncio.Event()
        worker.entered.clear()

        await queue.enqueue('work', {'value': 1})
        await asyncio.wait_for(worker.entered.wait(), LIMIT)
        await queue.enqueue('work', {'value': 2})

        caller = asyncio.create_task(queue.replay_deadletter(job_id))
        await asyncio.sleep(0.02)
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
    finally:
        if worker.gate is not None:
            worker.gate.set()
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert 99 in worker.seen, (
        'Cancelling the caller, for example a timed-out HTTP request, aborted the replay. '
        'The operator sees an error, and the dead letter may or may not have moved.'
    )
    assert not await rows(path, 'dead_letters'), 'The replayed job is still a dead letter.'


async def test_handler_can_replay_on_its_own_queue(tmp_path):
    path = str(tmp_path / 'jobs.db')
    queue = TaskQueue(job_log=await open_log(path))
    errors = []

    @queue.job('replayer', Payload, RetryPolicy(max_retries=1, delay_seconds=0))
    async def replayer(value):
        try:
            await queue.replay_deadletter('any-id')
        except RuntimeError as exc:
            errors.append(exc)

    await queue.start()
    try:
        await queue.enqueue('replayer', {'value': 1})
    finally:
        await asyncio.wait_for(queue.stop(), LIMIT)

    assert len(errors) == 1, (
        'A handler replayed onto its own queue. With a full queue, it waits for a slot '
        'that only it can free, and the queue deadlocks.'
    )


# --- Crash safety -----------------------------------------------------


async def test_job_moved_before_a_crash_is_never_recovered(tmp_path):
    path = str(tmp_path / 'jobs.db')
    worker = Worker()
    queue = await make_queue(path, worker)
    await queue.start()
    job_id = await make_dead_letter(queue, path, value=4)
    await asyncio.wait_for(queue.stop(), LIMIT)

    # The process dies after the move commits but before the row is queued.
    log = SqliteJobLog(path)
    await log.start()
    try:
        assert await log.replay_deadletter(job_id) is not None
    finally:
        await log.stop()

    worker.fail = False
    await queue.start()
    await asyncio.wait_for(queue.stop(), LIMIT)

    assert worker.seen == [4], (
        'A job moved back to jobs just before a crash never ran after restart. '
        'Replay is not crash-safe.'
    )
    assert not await rows(path) and not await rows(path, 'dead_letters'), (
        'A recovered replay left rows behind.'
    )

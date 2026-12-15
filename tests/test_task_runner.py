import asyncio
import contextlib

import pytest

from aiotasks.task_runner import TaskRunner

pytestmark = pytest.mark.asyncio

LIMIT = 2  # seconds before a hung test is declared dead


async def wait(awaitable):
    return await asyncio.wait_for(awaitable, LIMIT)


# --- Bugs already fixed. These keep them fixed. ---

async def test_one_failure_kills_repeating_task():
    runner = TaskRunner()
    survived = asyncio.Event()
    runs = 0

    @runner.task('sync', interval=0.01)
    async def sync():
        nonlocal runs
        runs += 1
        if runs == 1:
            raise RuntimeError('network blip')
        survived.set()

    await runner.start()
    try:
        await wait(survived.wait())
    finally:
        await wait(runner.stop())


async def test_task_still_runs_after_resource_is_closed():
    runner = TaskRunner()
    started = asyncio.Event()
    log = []

    @runner.on_startup
    async def open_resource():
        return 'connection'

    @runner.on_shutdown
    async def close_resource(ctx):
        log.append('closed')

    @runner.task('long')
    async def long_task(ctx):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            log.append('task ended')

    await runner.start()
    await wait(started.wait())
    await wait(runner.stop())
    assert log == ['task ended', 'closed'], \
        'A task was still using the connection when it closed'


async def test_runner_cannot_restart_after_stop():
    runner = TaskRunner()
    runs = asyncio.Queue()

    @runner.task('once')
    async def once():
        runs.put_nowait('ran')

    for _ in range(2):
        await runner.start()
        await wait(runs.get())
        await wait(runner.stop())


# --- New attacks. ---

async def test_startup_hook_returning_none_is_accepted_silently():
    runner = TaskRunner()

    @runner.on_startup
    async def setup():
        return None

    @runner.task('work')
    async def work(ctx):
        pass

    with pytest.raises(RuntimeError):
        await wait(runner.start())


async def test_failed_shutdown_hook_leaves_runner_stuck():
    runner = TaskRunner()

    @runner.on_startup
    async def setup():
        return 'connection'

    @runner.on_shutdown
    async def teardown(ctx):
        raise RuntimeError('close failed')

    await runner.start()
    # Raising or logging are both fine. Getting stuck is not.
    with contextlib.suppress(RuntimeError):
        await wait(runner.stop())

    try:
        await wait(runner.start())
    except ValueError:
        pytest.fail('One failed close means the runner can never start again')


async def test_duplicate_name_silently_drops_first_task():
    runner = TaskRunner()

    @runner.task('cleanup')
    async def first():
        pass

    with pytest.raises(ValueError):
        @runner.task('cleanup')
        async def second():
            pass


async def test_zero_interval_is_accepted():
    runner = TaskRunner()

    with pytest.raises(ValueError):
        @runner.task('busy', interval=0)
        async def busy():
            pass


async def test_two_starts_at_once_run_every_task_twice():
    runner = TaskRunner()
    gate = asyncio.Event()
    opened = 0

    @runner.on_startup
    async def setup():
        nonlocal opened
        opened += 1
        await gate.wait()
        return 'connection'

    starts = [asyncio.create_task(runner.start()) for _ in range(2)]
    await asyncio.sleep(0)  # let both callers reach the hook
    gate.set()
    await wait(asyncio.gather(*starts, return_exceptions=True))
    await wait(runner.stop())
    assert opened == 1, \
        'Two connections opened but only one is ever closed, and every task runs twice'


async def test_two_stops_at_once_close_resource_twice():
    runner = TaskRunner()
    gate = asyncio.Event()
    closed = 0

    @runner.on_startup
    async def setup():
        return 'connection'

    @runner.on_shutdown
    async def teardown(ctx):
        nonlocal closed
        closed += 1
        await gate.wait()

    await runner.start()
    stops = [asyncio.create_task(runner.stop()) for _ in range(2)]
    for _ in range(5):  # let both callers reach the hook
        await asyncio.sleep(0)
    gate.set()
    await wait(asyncio.gather(*stops, return_exceptions=True))
    assert closed == 1, 'The same connection was closed twice'

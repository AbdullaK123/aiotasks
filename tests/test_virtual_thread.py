import asyncio

import pytest

from aiotasks.execution.virtual_thread import VirtualThread

pytestmark = pytest.mark.asyncio

LIMIT = 1  # seconds before a hung test is declared dead


async def wait(awaitable):
    return await asyncio.wait_for(awaitable, LIMIT)


async def settle():
    # Let spawned tasks run until they block.
    for _ in range(5):
        await asyncio.sleep(0)


def echo_thread(log):
    """Each thread opens its own resource and logs what it receives."""
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {'open': True}

    @thread.on_shutdown
    async def shutdown(ctx):
        ctx['open'] = False
        log.append('closed')

    @thread.handler
    async def handler(ctx, inbox):
        try:
            async for message in inbox:
                log.append((id(ctx), message))
        finally:
            log.append(('handler ended', ctx['open']))

    return thread


def crashing_thread():
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    @thread.handler
    async def handler(ctx, inbox):
        raise RuntimeError('boom')

    return thread


# --- Bugs already fixed. These keep them fixed. ---

async def test_spawned_threads_share_one_mailbox():
    log = []
    chat = echo_thread(log)
    alice = await chat.spawn('alice')
    bob = await chat.spawn('bob')
    try:
        await alice.send('for alice')
        await settle()
        assert [m for _, m in log] == ['for alice']
        await bob.send('for bob')
        await settle()
        senders = {ctx for ctx, _ in log}
        assert len(senders) == 2, "Bob's thread handled a message sent to Alice"
    finally:
        await wait(alice.stop())
        await wait(bob.stop())


async def test_resource_closed_while_handler_runs():
    log = []
    alice = await echo_thread(log).spawn('alice')
    await settle()
    await wait(alice.stop())
    assert log == [('handler ended', True), 'closed'], \
        'The handler was still running when its resource closed'


async def test_stopping_one_thread_stops_another():
    log = []
    chat = echo_thread(log)
    alice = await chat.spawn('alice')
    bob = await chat.spawn('bob')
    await wait(alice.stop())
    try:
        assert bob.running and not bob.ended, 'Stopping Alice took Bob down too'
        await bob.send('still here')
        await settle()
        assert log[-1][1] == 'still here'
    finally:
        await wait(bob.stop())


async def test_stop_without_shutdown_hook_crashes():
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    @thread.handler
    async def handler(ctx, inbox):
        await asyncio.Event().wait()

    handle = await thread.spawn('plain')
    await wait(handle.stop(grace_period=0.05))
    assert not handle.running


async def test_crashed_handler_cannot_be_stopped():
    handle = await crashing_thread().spawn('bad')
    await settle()
    await wait(handle.stop())
    assert not handle.running, 'A crashed thread stayed stuck and can never be cleaned up'


async def test_crashed_thread_swallows_messages():
    handle = await crashing_thread().spawn('bad')
    await settle()
    try:
        with pytest.raises(RuntimeError, match='crashed'):
            await wait(handle.send('lost'))
    finally:
        await wait(handle.stop())


async def test_finished_thread_swallows_messages():
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    @thread.handler
    async def handler(ctx, inbox):
        return

    handle = await thread.spawn('done')
    await settle()
    try:
        with pytest.raises(RuntimeError):
            await wait(handle.send('lost'))
    finally:
        await wait(handle.stop())


async def test_stopped_handle_can_be_restarted():
    handle = await crashing_thread().spawn('bad')
    await settle()
    await wait(handle.stop())
    with pytest.raises(RuntimeError):
        await wait(handle.start())  # one run per handle: spawn a new one instead


# --- New attacks. ---

async def test_full_mailbox_blocks_sender_forever():
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    @thread.handler
    async def handler(ctx, inbox):
        await asyncio.Event().wait()  # never reads

    handle = await thread.spawn('slow', inbox_size=1)
    try:
        await wait(handle.send('fills it'))
        with pytest.raises(TimeoutError):
            await wait(handle.send('no room', timeout=0.05))
    finally:
        await wait(handle.stop(grace_period=0.05))


async def test_two_stops_at_once_close_resource_twice():
    log = []
    alice = await echo_thread(log).spawn('alice')
    results = await wait(asyncio.gather(
        alice.stop(), alice.stop(), return_exceptions=True
    ))
    assert log.count('closed') == 1, 'The same resource was closed twice'
    assert results == [None, None], 'A second stop() failed, so callers must track who stops first'


async def test_spawn_without_handler_fails_silently():
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    with pytest.raises((TypeError, ValueError)):
        handle = await wait(thread.spawn('forgot handler'))
        await wait(handle.stop())


async def test_thread_stopping_itself_hangs():
    errors = []
    thread = VirtualThread()
    handles = {}

    @thread.on_startup
    async def startup():
        return {}

    @thread.handler
    async def handler(ctx, inbox):
        async for message in inbox:
            try:
                await handles['me'].stop()
            except RuntimeError as e:
                errors.append(e)

    handles['me'] = await thread.spawn('quitter')
    try:
        await wait(handles['me'].send('quit'))
        for _ in range(50):
            if errors:
                break
            await asyncio.sleep(0.01)
        assert errors, 'A handler that called stop() on itself got no error, and is stuck or still running'
        assert handles['me'].running, 'The refused stop() shut the thread down anyway'
    finally:
        await wait(handles['me'].stop())


async def test_returning_from_handler_does_not_end_thread():
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    @thread.handler
    async def handler(ctx, inbox):
        async for message in inbox:
            if message == 'quit':
                return

    handle = await thread.spawn('quitter')
    await wait(handle.send('quit'))
    await settle()
    try:
        assert handle.ended, 'The documented way to quit, returning, did not end the thread'
        with pytest.raises(RuntimeError):
            await wait(handle.send('after quit'))
    finally:
        await wait(handle.stop())


async def test_new_spawn_inherits_old_messages():
    received = []
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    @thread.handler
    async def handler(ctx, inbox):
        async for message in inbox:
            received.append(message)

    first = await thread.spawn('worker')
    await wait(first.stop())
    second = await thread.spawn('worker')
    try:
        await settle()
        assert received == [], 'A fresh thread got messages meant for an old one'
    finally:
        await wait(second.stop())


async def test_thread_that_returns_keeps_its_resource_open():
    log = []
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    @thread.on_shutdown
    async def shutdown(ctx):
        log.append('closed')

    @thread.handler
    async def handler(ctx, inbox):
        return

    handle = await thread.spawn('short')
    await wait(handle.join())
    assert log == ['closed'], 'A thread that finished on its own never closed its resource'


async def test_stop_drops_waiting_messages():
    handled = []
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    @thread.handler
    async def handler(ctx, inbox):
        async for message in inbox:
            await asyncio.sleep(0.01)  # a small database write
            handled.append(message)

    handle = await thread.spawn('writer')
    for i in range(3):
        await wait(handle.send(i))
    await wait(handle.stop(grace_period=LIMIT / 2))
    assert handled == [0, 1, 2], 'Messages accepted before stop() were thrown away'


async def test_stop_hangs_on_handler_that_ignores_inbox():
    log = []
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    @thread.on_shutdown
    async def shutdown(ctx):
        log.append('closed')

    @thread.handler
    async def handler(ctx, inbox):
        try:
            await asyncio.Event().wait()  # a monitor loop that never reads
        finally:
            log.append('handler ended')

    handle = await thread.spawn('monitor')
    await wait(handle.stop(grace_period=0.05))
    assert log == ['handler ended', 'closed'], \
        'A handler that ignores its inbox was never forced to stop'


async def test_send_after_stop_is_accepted():
    thread = VirtualThread()

    @thread.on_startup
    async def startup():
        return {}

    @thread.handler
    async def handler(ctx, inbox):
        async for message in inbox:
            pass

    handle = await thread.spawn('closed')
    await wait(handle.stop(grace_period=0.05))
    with pytest.raises(RuntimeError):
        await wait(handle.send('too late'))

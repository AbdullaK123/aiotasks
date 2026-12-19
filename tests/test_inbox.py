import asyncio

import pytest

from aiotasks.messaging.inbox import Inbox

pytestmark = pytest.mark.asyncio

LIMIT = 1  # seconds before a hung test is declared dead
FAST = 0.1  # a waiting reader must wake well inside this


def put(inbox, *items):
    # Inbox has no send side yet, so tests fill it directly.
    for item in items:
        inbox._queue.put_nowait(item)


# --- Bugs already fixed. These keep them fixed. ---

async def test_worker_loop_exits_when_inbox_is_empty():
    inbox = Inbox(maxsize=10)
    got = []

    async def worker():
        async for message in inbox:
            got.append(message)

    task = asyncio.create_task(worker())
    try:
        await asyncio.sleep(0.01)
        assert not task.done(), 'The worker quit before any message arrived'
        put(inbox, 'a')
        await asyncio.sleep(0.01)
        assert got == ['a'], 'The worker never handled a message sent after it started'
    finally:
        task.cancel()


async def test_drain_leaves_messages_behind():
    inbox = Inbox(maxsize=10)
    put(inbox, 1, 2, 3)
    assert inbox.drain() == [1, 2, 3], 'Drain skipped messages that were waiting'
    assert inbox.pending == 0


async def test_drain_on_empty_inbox_does_not_return_a_list():
    inbox = Inbox(maxsize=10)
    assert inbox.drain() == [], 'Callers that loop over the result crash on None'


async def test_batch_takes_more_than_size():
    inbox = Inbox(maxsize=10)
    put(inbox, 1, 2, 3, 4, 5)
    batch = await asyncio.wait_for(inbox.receive_batch(4), LIMIT)
    assert batch == [1, 2, 3, 4], 'A batch broke its size limit'
    assert inbox.pending == 1, 'The extra message was lost instead of left for later'


async def test_batch_of_one_takes_more_than_one():
    inbox = Inbox(maxsize=10)
    put(inbox, 1, 2, 3)
    batch = await asyncio.wait_for(inbox.receive_batch(1), LIMIT)
    assert batch == [1], 'A batch of one returned several messages'


async def test_partial_batch_is_lost():
    inbox = Inbox(maxsize=10)
    put(inbox, 1)
    batch = await asyncio.wait_for(inbox.receive_batch(4), LIMIT)
    assert batch == [1], 'A short batch came back empty, so its message is gone'


async def test_batch_reader_polls_instead_of_waiting():
    inbox = Inbox(maxsize=10)
    reader = asyncio.create_task(inbox.receive_batch(4))
    await asyncio.sleep(0.01)
    assert not reader.done(), 'The batch returned before anything arrived'
    put(inbox, 'a')
    batch = await asyncio.wait_for(reader, FAST)
    assert batch == ['a'], 'The batch reader is slow to see new messages'


# --- New attacks. ---

@pytest.mark.parametrize('size', [0, -1])
async def test_impossible_batch_size_is_accepted(size):
    inbox = Inbox(maxsize=10)
    put(inbox, 1)
    with pytest.raises(ValueError):
        await asyncio.wait_for(inbox.receive_batch(size), LIMIT)


async def test_batches_reorder_messages():
    inbox = Inbox(maxsize=20)
    put(inbox, *range(7))
    got = []
    async for batch in inbox.batches(3):
        got.extend(batch)
        if len(got) == 7:
            break
    assert got == list(range(7)), 'Messages came out in a different order than they went in'


async def test_two_workers_get_the_same_message():
    inbox = Inbox(maxsize=200)
    got = []

    async def worker():
        async for batch in inbox.batches(5):
            got.extend(batch)

    workers = [asyncio.create_task(worker()) for _ in range(2)]
    try:
        await asyncio.sleep(0.01)
        put(inbox, *range(100))
        for _ in range(50):
            if len(got) >= 100:
                break
            await asyncio.sleep(0.01)
    finally:
        for task in workers:
            task.cancel()
    assert sorted(got) == list(range(100)), 'Two workers handled the same message, or one was dropped'


async def test_batch_timeout_loses_message():
    inbox = Inbox(maxsize=10)
    with pytest.raises(TimeoutError):
        await inbox.receive_batch(4, timeout=0.01)
    put(inbox, 'late')
    assert inbox.drain() == ['late'], 'A message sent after a timeout went missing'


async def test_cancelled_reader_swallows_next_message():
    inbox = Inbox(maxsize=10)
    reader = asyncio.create_task(inbox.receive_batch(4))
    await asyncio.sleep(0.01)
    reader.cancel()
    await asyncio.gather(reader, return_exceptions=True)
    put(inbox, 'next')
    assert inbox.drain() == ['next'], 'A cancelled reader still took a message nobody will handle'

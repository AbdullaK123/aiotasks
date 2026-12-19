import asyncio

import pytest
from loguru import logger

from aiotasks.execution.actor import Actor

pytestmark = pytest.mark.asyncio

LIMIT = 1  # seconds before a hung test is declared dead


async def wait(awaitable):
    return await asyncio.wait_for(awaitable, LIMIT)


async def settle():
    for _ in range(5):
        await asyncio.sleep(0)


def cart_actor(handled):
    """A shopping cart. 'bad' items raise; everything else is added."""
    cart = Actor()

    @cart.on_startup
    async def startup():
        return {'items': []}

    @cart.handler
    async def handle(ctx, item):
        if item == 'bad':
            raise ValueError('bad item')
        ctx['items'].append(item)
        handled.append((id(ctx), item))

    return cart


@pytest.fixture
def errors():
    records = []
    sink = logger.add(lambda message: records.append(message.record), level='ERROR')
    yield records
    logger.remove(sink)


# --- Bugs already fixed. These keep them fixed. ---

async def test_one_bad_message_kills_actor():
    handled = []
    alice = await cart_actor(handled).spawn('alice-cart')
    try:
        await wait(alice.send('apple'))
        await wait(alice.send('bad'))
        await wait(alice.send('pear'))
        await settle()
        assert [item for _, item in handled] == ['apple', 'pear'], \
            'One bad item stopped the cart from taking any more'
        assert not alice.crashed
    finally:
        await wait(alice.stop(grace_period=0.05))


async def test_error_log_does_not_say_whose_cart(errors):
    cart = cart_actor([])
    alice = await cart.spawn('alice-cart')
    bob = await cart.spawn('bob-cart')
    try:
        await wait(bob.send('bad'))
        await settle()
        names = [record['extra'].get('name') for record in errors]
        assert names == ['bob-cart'], \
            'The error log does not say which cart failed, or logs it more than once'
    finally:
        await wait(alice.stop(grace_period=0.05))
        await wait(bob.stop(grace_period=0.05))


async def test_handler_decorator_hides_user_function():
    cart = Actor()

    async def handle(ctx, item):
        pass

    assert cart.handler(handle) is handle, \
        'The decorator swapped the user\'s function for a wrapper'


async def test_carts_share_state():
    handled = []
    cart = cart_actor(handled)
    alice = await cart.spawn('alice-cart')
    bob = await cart.spawn('bob-cart')
    try:
        await wait(alice.send('apple'))
        await wait(bob.send('pear'))
        await settle()
        contexts = {ctx for ctx, _ in handled}
        assert len(contexts) == 2, "Bob's item landed in Alice's cart"
    finally:
        await wait(alice.stop(grace_period=0.05))
        await wait(bob.stop(grace_period=0.05))


# --- New attacks. ---

async def test_messages_handled_out_of_order():
    handled = []
    alice = await cart_actor(handled).spawn('alice-cart')
    try:
        for item in range(20):
            await wait(alice.send(item))
        await settle()
        assert [item for _, item in handled] == list(range(20)), \
            'Items were handled in a different order than they were sent'
    finally:
        await wait(alice.stop(grace_period=0.05))


async def test_two_messages_handled_at_once():
    active = 0
    most = 0
    counter = Actor()

    @counter.on_startup
    async def startup():
        return {'value': 0}

    @counter.handler
    async def handle(ctx, amount):
        nonlocal active, most
        active += 1
        most = max(most, active)
        value = ctx['value']
        await asyncio.sleep(0.005)  # a slow read-modify-write
        ctx['value'] = value + amount
        active -= 1

    handle_ = await counter.spawn('counter')
    try:
        for _ in range(5):
            await wait(handle_.send(1))
        for _ in range(50):
            if most and not active and handle_._inbox.empty:
                break
            await asyncio.sleep(0.01)
    finally:
        await wait(handle_.stop(grace_period=0.5))
    assert most == 1, 'Two messages ran at once, so updates to the state were lost'


async def test_stop_drops_waiting_messages():
    handled = []
    alice = await cart_actor(handled).spawn('alice-cart')
    for item in ('apple', 'pear', 'plum'):
        await wait(alice.send(item))
    await wait(alice.stop(grace_period=0.5))
    assert [item for _, item in handled] == ['apple', 'pear', 'plum'], \
        'Items accepted before stop() were thrown away'


async def test_slow_message_blocks_stop_forever():
    cart = Actor()
    log = []

    @cart.on_startup
    async def startup():
        return {}

    @cart.on_shutdown
    async def shutdown(ctx):
        log.append('closed')

    @cart.handler
    async def handle(ctx, item):
        await asyncio.Event().wait()  # a call that never returns

    alice = await cart.spawn('alice-cart')
    await wait(alice.send('stuck'))
    await settle()
    await wait(alice.stop(grace_period=0.05))
    assert log == ['closed'], 'A stuck message kept the cart from ever shutting down'


async def test_actor_stopping_itself_kills_it():
    cart = Actor()
    handles = {}
    handled = []

    @cart.on_startup
    async def startup():
        return {}

    @cart.handler
    async def handle(ctx, item):
        if item == 'quit':
            await handles['me'].stop()
        handled.append(item)

    handles['me'] = await cart.spawn('alice-cart')
    try:
        await wait(handles['me'].send('quit'))
        await wait(handles['me'].send('apple'))
        await settle()
        assert handled == ['apple'], 'A refused self-stop broke the cart'
    finally:
        await wait(handles['me'].stop(grace_period=0.05))


async def test_second_handler_silently_replaces_first():
    cart = Actor()

    @cart.handler
    async def first(ctx, item):
        pass

    with pytest.raises(ValueError):
        @cart.handler
        async def second(ctx, item):
            pass


async def test_spawn_without_handler_starts_dead_actor():
    cart = Actor()
    with pytest.raises(ValueError):
        handle = await wait(cart.spawn('nothing'))
        await wait(handle.stop(grace_period=0.05))

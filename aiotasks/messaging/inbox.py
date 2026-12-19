from collections.abc import AsyncGenerator, Callable, Awaitable
import asyncio


class Inbox[T]:

    def __init__(
        self,
        maxsize: int
    ):
        self._queue: asyncio.Queue[T] = asyncio.Queue(maxsize=maxsize)

    @property
    def pending(self) -> int:
        return self._queue.qsize()

    @property
    def empty(self) -> int:
        return self._queue.empty()

    async def receive(self, timeout: float | None = None) -> T:
        async with asyncio.timeout(delay=timeout):
            return await self._queue.get()

    def receive_nowait(self) -> T:
        return self._queue.get_nowait()

    async def receive_batch(
        self,
        size: int,
        timeout: float | None = None
    ) -> list[T]:

        if size <= 0:
            raise ValueError("Batch size must be a positive integer greater than 0")

        first = await self.receive(timeout)

        batch = [first]

        if size == 1:
            return batch

        while not self.empty:
            batch.append(self.receive_nowait())
            if len(batch) == size:
                return batch
        else:
            return batch

    async def __aiter__(self) -> AsyncGenerator[T]:
        while True:
            yield await self._queue.get()

    async def batches(
        self,
        size: int,
    ) -> AsyncGenerator[list[T]]:
        while True:
            yield await self.receive_batch(size)

    def drain(self) -> list[T]:
        items: list[T] = []
        while not self.empty:
            items.append(self.receive_nowait())
        return items


def connect[M](inbox: Inbox[M]) -> Callable[[M, float | None], Awaitable[None]]:
    async def send(message: M, timeout: float | None = None):
        async with asyncio.timeout(timeout):
            await inbox._queue.put(message)
    return send
from collections.abc import AsyncGenerator, Callable, Awaitable
import asyncio


class InboxClosedError(RuntimeError):
    pass


class Inbox[T]:

    def __init__(self, maxsize: int):
        self._queue: asyncio.Queue[T] = asyncio.Queue(
            maxsize=maxsize
        )
        self._closed = False

    @property
    def pending(self) -> int:
        return self._queue.qsize()

    @property
    def empty(self) -> bool:
        return self._queue.empty()

    @property
    def closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        if self._closed:
            return

        self._closed = True
        self._queue.shutdown(immediate=False)

    async def receive(
        self,
        timeout: float | None = None,
    ) -> T:
        try:
            async with asyncio.timeout(timeout):
                return await self._queue.get()

        except asyncio.QueueShutDown as exc:
            raise InboxClosedError(
                "Inbox is closed"
            ) from exc

    def receive_nowait(self) -> T:
        try:
            return self._queue.get_nowait()

        except asyncio.QueueShutDown as exc:
            raise InboxClosedError(
                "Inbox is closed"
            ) from exc

    async def receive_batch(
        self,
        size: int,
        timeout: float | None = None,
    ) -> list[T]:
        if size <= 0:
            raise ValueError(
                "Batch size must be positive"
            )

        batch = [await self.receive(timeout)]

        while len(batch) < size and not self.empty:
            batch.append(self.receive_nowait())

        return batch

    async def __aiter__(self) -> AsyncGenerator[T]:
        while True:
            try:
                message = await self.receive()
            except InboxClosedError:
                return

            yield message

    async def batches(
        self,
        size: int,
    ) -> AsyncGenerator[list[T]]:
        while True:
            try:
                batch = await self.receive_batch(size)
            except InboxClosedError:
                return

            yield batch

    def drain(self) -> list[T]:
        items: list[T] = []

        while not self.empty:
            items.append(self.receive_nowait())

        return items


def create_inbox_publisher[M](
    inbox: Inbox[M],
) -> Callable[[M, float | None], Awaitable[None]]:

    async def send(
        message: M,
        timeout: float | None = None,
    ) -> None:
        try:
            async with asyncio.timeout(timeout):
                await inbox._queue.put(message)

        except asyncio.QueueShutDown as exc:
            raise InboxClosedError(
                "Cannot send to a closed inbox"
            ) from exc

    return send
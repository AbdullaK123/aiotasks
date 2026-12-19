import asyncio
from collections.abc import Callable, Awaitable

from aiotasks.execution.virtual_thread import (
    VirtualThread,
    VirtualThreadHandle,
)
from aiotasks.messaging import Inbox
from aiotasks.types import StartupHook, ShutdownHook
from loguru import logger


type ActorHandler[T, M] = Callable[
    [T, M], Awaitable[None]
]


class Actor[T, M]:

    def __init__(self):
        self._thread = VirtualThread[T, M]()

    def on_startup(
        self,
        hook: StartupHook[T],
    ) -> StartupHook[T]:
        return self._thread.on_startup(hook)

    def on_shutdown(
        self,
        hook: ShutdownHook[T],
    ) -> ShutdownHook[T]:
        return self._thread.on_shutdown(hook)

    def handler(
        self,
        handler: ActorHandler[T, M],
    ) -> ActorHandler[T, M]:

        if self._thread._handler is not None:
            raise ValueError("An actor can have only one handler")

        async def thread_handler(
            ctx: T,
            inbox: Inbox[M],
        ) -> None:
            async for message in inbox:
                try:
                    await handler(ctx, message)

                except Exception:
                    task = asyncio.current_task()

                    logger.exception(
                        "actor.error",
                        name=task.get_name() if task else None,
                    )

        self._thread.handler(thread_handler)

        return handler

    async def spawn(
        self,
        name: str,
        inbox_size: int = 100,
    ) -> VirtualThreadHandle[T, M]:
        return await self._thread.spawn(
            name=name,
            inbox_size=inbox_size,
        )
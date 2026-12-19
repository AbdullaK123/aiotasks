import asyncio
from collections.abc import Awaitable, Callable
from typing import cast

from aiotasks.messaging import Inbox
from aiotasks.messaging.inbox import create_inbox_publisher, InboxClosedError
from aiotasks.types import StartupHook, ShutdownHook
from loguru import logger


type ThreadHandler[T, M] = Callable[
    [T, Inbox[M]], Awaitable[None]
]


class VirtualThreadHandle[T, M]:

    def __init__(
        self,
        name: str,
        inbox: Inbox[M],
        on_startup: StartupHook[T] | None,
        on_shutdown: ShutdownHook[T] | None,
        handler: ThreadHandler[T, M],
    ):
        self._name = name
        self._inbox = inbox
        self._handler = handler
        self._on_startup = on_startup
        self._on_shutdown = on_shutdown
        self._dispatcher = create_inbox_publisher(inbox)

        self._task: asyncio.Task[None] | None = None
        self._done_listener: asyncio.Task[None] | None = None
        self._lifecycle_lock = asyncio.Lock()

        self._started = False
        self._stopping = False
        self._error: BaseException | None = None
        self._shutdown_error: BaseException | None = None

    @property
    def name(self) -> str:
        return self._name

    @property
    def started(self) -> bool:
        return self._started

    @property
    def running(self) -> bool:
        return (
            self._task is not None
            and not self._task.done()
            and not self._stopping
        )

    @property
    def ended(self) -> bool:
        return (
            self._done_listener is not None
            and self._done_listener.done()
        )

    @property
    def crashed(self) -> bool:
        return self._error is not None

    @property
    def error(self) -> BaseException | None:
        return self._error

    @property
    def shutdown_error(self) -> BaseException | None:
        return self._shutdown_error

    async def _run(self, ctx: T) -> None:
        try:
            await self._handler(ctx, self._inbox)

        except InboxClosedError:
            pass

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            self._error = exc

            logger.exception(
                "virtual_thread.error",
                name=self._name,
            )

    async def _listen_for_completion(
        self,
        task: asyncio.Task[None],
        ctx: T,
    ) -> None:
        try:
            await task

        except asyncio.CancelledError:
            pass

        finally:
            self._stopping = True

            try:
                if self._on_shutdown is not None:
                    await self._on_shutdown(ctx)

            except asyncio.CancelledError as exc:
                self._shutdown_error = exc
                raise

            except Exception as exc:
                self._shutdown_error = exc
                logger.exception(
                    "virtual_thread.shutdown_failed",
                    name=self._name,
                )

            finally:
                try:
                    self._inbox.drain()

                except Exception as exc:
                    if self._shutdown_error is None:
                        self._shutdown_error = exc

                    logger.exception(
                        "virtual_thread.inbox_drain_failed",
                        name=self._name,
                    )

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._started:
                raise RuntimeError(
                    "Virtual thread handles cannot be restarted"
                )

            self._started = True

            if self._on_startup is not None:
                ctx = await self._on_startup()

                if ctx is None:
                    raise RuntimeError(
                        "Startup hook must return a non-null context"
                    )
            else:
                ctx = cast(T, None)

            self._task = asyncio.create_task(
                self._run(ctx),
                name=self._name,
            )

            self._done_listener = asyncio.create_task(
                self._listen_for_completion(self._task, ctx),
                name=f"{self._name}:completion",
            )

    async def send(
        self,
        message: M,
        timeout: float | None = None,
    ) -> None:
        if self._task is None:
            raise RuntimeError(
                "Virtual thread has not successfully started"
            )

        if self.crashed:
            raise RuntimeError(
                f"Virtual thread '{self._name}' has crashed"
            ) from self._error

        if not self.running:
            raise RuntimeError(
                f"Virtual thread '{self._name}' is no longer running"
            )

        await self._dispatcher(message, timeout)

    def _check_self_wait(self) -> None:
        if asyncio.current_task() in (
            self._task,
            self._done_listener,
        ):
            raise RuntimeError(
                "A virtual thread cannot wait for itself"
            )

    async def join(self) -> None:
        self._check_self_wait()

        async with self._lifecycle_lock:
            listener = self._done_listener

            if listener is None:
                raise RuntimeError(
                    "Virtual thread has not successfully started"
                )

        await asyncio.shield(listener)

    async def stop(
        self,
        grace_period: float = 5.0,
    ) -> None:
        self._check_self_wait()

        if grace_period < 0:
            raise ValueError("Grace period cannot be negative")

        async with self._lifecycle_lock:
            task = self._task
            listener = self._done_listener

            if task is None or listener is None:
                raise RuntimeError(
                    "Virtual thread has not successfully started"
                )

            if not self._stopping:
                self._stopping = True
                self._inbox.close()

                if not task.done():
                    timer = asyncio.get_running_loop().call_later(
                        grace_period,
                        task.cancel,
                    )

                    task.add_done_callback(
                        lambda _: timer.cancel()
                    )

        await asyncio.shield(listener)


class VirtualThread[T, M]:

    def __init__(self):
        self._on_startup: StartupHook[T] | None = None
        self._on_shutdown: ShutdownHook[T] | None = None
        self._handler: ThreadHandler[T, M] | None = None

    def on_startup(
        self,
        hook: StartupHook[T],
    ) -> StartupHook[T]:
        self._on_startup = hook
        return hook

    def on_shutdown(
        self,
        hook: ShutdownHook[T],
    ) -> ShutdownHook[T]:
        if self._on_startup is None:
            raise ValueError(
                "Cannot declare shutdown hook without startup hook"
            )

        self._on_shutdown = hook
        return hook

    def handler(
        self,
        handler: ThreadHandler[T, M],
    ) -> ThreadHandler[T, M]:
        if self._handler is not None:
            raise ValueError("A virtual thread can only have one handler")
        self._handler = handler
        return handler

    async def spawn(
        self,
        name: str,
        inbox_size: int = 100,
    ) -> VirtualThreadHandle[T, M]:
        if self._handler is None:
            raise ValueError(
                "Cannot spawn a virtual thread with no handler"
            )

        if inbox_size <= 0:
            raise ValueError(
                "Inbox size must be positive"
            )

        handle = VirtualThreadHandle[T, M](
            name=name,
            inbox=Inbox[M](maxsize=inbox_size),
            on_startup=self._on_startup,
            on_shutdown=self._on_shutdown,
            handler=self._handler,
        )

        await handle.start()

        return handle
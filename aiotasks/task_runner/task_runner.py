import asyncio
from dataclasses import dataclass
from collections.abc import Callable, Awaitable
from loguru import logger
from aiotasks.types import Task, StartupHook, ShutdownHook



@dataclass
class RegisteredTask[T]:
    task: Task[T]
    name: str
    interval: int | None = None


class TaskRunner[T]:

    def __init__(self):
        self._ctx: T | None = None
        self._running: bool = False
        self._ctx_initialized: bool = False
        self._running_tasks: set[asyncio.Task] = set()
        self._lifecycle_lock: asyncio.Lock = asyncio.Lock()
        self._on_startup: StartupHook[T] = None
        self._on_shutdown: ShutdownHook[T] = None
        self._registered_tasks: dict[str, RegisteredTask[T]] = {}

    def task(self, name: str, interval: int | None = None) -> Callable:
        if interval is not None and interval <= 0:
            raise ValueError("Interval must be positive")

        def decorator(task: Task[T]) -> Callable:
            
            if self._registered_tasks.get(name) is not None:
                raise ValueError("Can not have duplicate task names")

            self._registered_tasks[name] = RegisteredTask(
                task=task,
                name=name,
                interval=interval
            )
            return task

        return decorator


    def on_startup(self, hook: StartupHook[T]) -> StartupHook[T]:
        self._on_startup = hook
        return hook

    def on_shutdown(self, hook: ShutdownHook[T]) -> ShutdownHook[T]:
        if self._on_startup is None:
            raise ValueError(
                "Can not declare shutdown hook without startup hook"
            )
        self._on_shutdown = hook
        return hook

    async def _run_task(self, task: RegisteredTask[T]):
        
        async def _run():
            try:
                if self._ctx is not None and self._ctx_initialized:
                    await task.task(self._ctx)
                else:
                    await task.task()
            except Exception as e:
                logger.exception("runner.error", name=task.name)

        if task.interval is None:
            await _run()
        else:
            while True:
                await _run()
                await asyncio.sleep(task.interval)

    async def _cancel_tasks(self):

        tasks = tuple(self._running_tasks)

        for task in tasks:
            task.cancel()

        await asyncio.gather(
            *tasks,
            return_exceptions=True
        )

        self._running_tasks.clear()

    async def start(self):
        async with self._lifecycle_lock:
            if self._running:
                raise ValueError("Can not start task runner twice")
            
            if self._on_startup is not None:
                self._ctx = await self._on_startup()
                if self._ctx is None:
                    raise RuntimeError("Invalid startup hook returned none. Startup hook must return non nullable context.")
                self._ctx_initialized = True

            self._running = True

            for task in self._registered_tasks.values():
                scheduled = asyncio.create_task(
                    self._run_task(task)
                )
                self._running_tasks.add(scheduled)

    async def stop(self):
        async with self._lifecycle_lock:
            if not self._running:
                raise ValueError("Can not stop a task runner that has not started yet")

            await self._cancel_tasks()

            if self._on_shutdown is not None and self._ctx_initialized:
                try:
                    await self._on_shutdown(self._ctx)
                except Exception as e:
                    logger.exception("runner.shutdown_failed")

            self._ctx = None
            self._ctx_initialized = False
            self._running = False
        
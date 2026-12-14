import asyncio
import uuid
from tenacity import retry, stop_after_attempt, wait_exponential, RetryCallState, RetryError
from collections.abc import Callable, Awaitable
from pydantic import BaseModel, ValidationError
from dataclasses import dataclass
from loguru import logger
from .event_log import EventLog

type StartupHook[T] = Callable[[], Awaitable[T]]
type ShutdownHook[T] = Callable[[T], Awaitable[None]]
type EventHandler = Callable[..., Awaitable[None]]


@dataclass
class RetryPolicy:
    max_retries: int = 3
    delay_seconds: float = 1.0
    backoff_multiplier: float = 2.0  # 1s, 2s, 4s

@dataclass
class RegisteredHandler:
    handler: EventHandler
    payload_schema: type[BaseModel]
    retry_policy: RetryPolicy


class TaskQueue[T]:

    def __init__(
        self,
        *,
        db_path: str,
        maxsize: int = 100,
        handler_timeout_seconds: float = 5,
        max_concurrent_events: int = 10,
        admission_timeout_seconds: float = 5
    ):
        if maxsize < 1:
            raise ValueError("maxsize must be positive")

        if max_concurrent_events < 1:
            raise ValueError(
                "max_concurrent_events must be positive"
            )

        if handler_timeout_seconds <= 0:
            raise ValueError(
                "handler_timeout_seconds must be positive"
            )

        if admission_timeout_seconds <= 0:
            raise ValueError(
                "admission_timeout_seconds must be positive"
            )

        self._inbox = asyncio.Queue(maxsize=maxsize)

        self._handler_timeout_seconds = handler_timeout_seconds
        self._admission_timeout_seconds = admission_timeout_seconds

        self._max_concurrent_events = max_concurrent_events
        self._semaphore = asyncio.Semaphore(
            max_concurrent_events
        )

        # Reserve queue capacity before persisting an event.
        self._queue_slots = asyncio.BoundedSemaphore(maxsize)

        self._lifecycle_lock = asyncio.Lock()

        self._on_startup: StartupHook[T] | None = None
        self._on_shutdown: ShutdownHook[T] | None = None

        self._ctx: T | None = None
        self._context_initialized = False

        self._handlers: dict[str, RegisteredHandler] = {}

        self._running = False
        self._listen_loop: asyncio.Task | None = None

        self._running_tasks: set[asyncio.Task] = set()
        self._publishing_tasks: set[asyncio.Task] = set()

        self._event_log = EventLog(path=db_path)

    @property
    def running(self) -> bool:
        return (
            self._running
            and self._listen_loop is not None
            and not self._listen_loop.done()
        )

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

    def on(
        self,
        name: str,
        payload_schema: type[BaseModel],
        retry_policy: RetryPolicy
    ) -> Callable:

        if retry_policy.max_retries < 1:
            raise ValueError("max_retries must be positive")

        def decorator(func: EventHandler) -> EventHandler:
            if name in self._handlers:
                raise ValueError(
                    "Only one handler per event type is allowed"
                )

            self._handlers[name] = RegisteredHandler(
                handler=func,
                payload_schema=payload_schema,
                retry_policy=retry_policy
            )

            return func

        return decorator

    async def _on_retry(self, event_id: str, state: RetryCallState):
        await self._event_log.update(
            event_id,
            attempts=state.attempt_number,
            last_error=str(state.outcome.exception())
        )

    async def _run_handler(
        self,
        handler: RegisteredHandler,
        event_id: str,
        event: str,
        payload: str
    ):
        try:
            try:
                validated_payload = handler.payload_schema.model_validate_json(payload)
            except ValidationError as e:
                await self._event_log.update(event_id, 0, str(e))
                await self._event_log.write_to_deadletter(event_id)
                return

            async def on_retry(state: RetryCallState):
                await self._on_retry(event_id, state)

            async def execute_handler():
                async with asyncio.timeout(self._handler_timeout_seconds):
                    if self._context_initialized:
                        await handler.handler(self._ctx, **dict(validated_payload))
                    else:
                        await handler.handler(**dict(validated_payload))

            retrier = retry(
                stop=stop_after_attempt(handler.retry_policy.max_retries),
                wait=wait_exponential(
                    multiplier=handler.retry_policy.delay_seconds,
                    exp_base=handler.retry_policy.backoff_multiplier
                ),
                before_sleep=on_retry,
            )

            try:
                await retrier(execute_handler)()
            except RetryError as e:
                error = str(e.last_attempt.exception())
                await self._event_log.update(
                    event_id, e.last_attempt.attempt_number, error
                )
                await self._event_log.write_to_deadletter(event_id)
                logger.error("task_queue.retries_exhausted", event=event,
                             event_id=event_id, error=error)
            else:
                await self._event_log.done(event_id)

        except Exception:
            logger.exception("task_queue.handler_failed", event=event,
                             event_id=event_id)
        finally:
            self._semaphore.release()
            self._inbox.task_done()

    async def _schedule_task(
        self,
        handler: RegisteredHandler,
        event_id: str,
        event: str,
        payload: str
    ):
        # The listener has already acquired the semaphore.
        task = asyncio.create_task(
            self._run_handler(
                handler,
                event_id,
                event,
                payload
            )
        )

        self._running_tasks.add(task)
        task.add_done_callback(self._running_tasks.discard)

    async def _listen(self):
        while True:
            # Acquire execution capacity before removing work
            # from the inbox.
            await self._semaphore.acquire()

            try:
                event_id, event, payload = await self._inbox.get()
            except BaseException:
                self._semaphore.release()
                raise

            self._queue_slots.release()

            handler = self._handlers.get(event)

            if handler is not None:
                await self._schedule_task(
                    handler,
                    event_id,
                    event,
                    payload
                )

            else:
                logger.error(
                    "task_queue.unregistered_event",
                    event=event,
                    event_id=event_id
                )

                try:
                    await self._event_log.update(event_id, 0, "Unregistered event")
                    await self._event_log.write_to_deadletter(event_id)
                except Exception:
                    logger.exception(
                        "task_queue.wal_failure",
                        event_id=event_id
                    )
                finally:
                    self._semaphore.release()
                    self._inbox.task_done()

    async def _recover(self):
        # Recovery uses the same bounded queue as ordinary
        # publication, rather than scheduling handlers directly.
        async for event_id, event, payload in self._event_log.recover():
            await self._queue_slots.acquire()

            self._inbox.put_nowait(
                (event_id, event, payload)
            )

    async def _publish(self, event: str, payload: str) -> str:
        async with asyncio.timeout(
            self._admission_timeout_seconds
        ):
            await self._queue_slots.acquire()

        enqueued = False

        try:
            if self._listen_loop is None or self._listen_loop.done():
                raise RuntimeError("Event bus listener is unavailable")

            event_id = uuid.uuid4().hex

            await self._event_log.write(
                event_id=event_id,
                event=event,
                payload=payload
            )

            self._inbox.put_nowait(
                (event_id, event, payload)
            )

            enqueued = True

            return event_id

        finally:
            if not enqueued:
                self._queue_slots.release()

    async def publish(self, event: str, payload: dict) -> str:
        if not self.running:
            raise ValueError(
                "Can not publish to a bus that is not running"
            )

        # Prevent handlers from waiting for capacity in their
        # own bus while occupying its execution capacity.
        if asyncio.current_task() in self._running_tasks:
            raise RuntimeError(
                "Handlers can not publish to their own event bus"
            )

        handler = self._handlers.get(event)

        if handler is None:
            raise ValueError(f"Unregistered event: {event}")

        # Validate and serialize before admitting the event.
        # The persisted and queued payloads are identical.
        snapshot = (
            handler.payload_schema
            .model_validate(payload)
            .model_dump_json(round_trip=True)
        )

        task = asyncio.create_task(
            self._publish(event, snapshot)
        )

        self._publishing_tasks.add(task)

        def on_done(task: asyncio.Task):
            self._publishing_tasks.discard(task)

            if not task.cancelled():
                exc = task.exception()
                if exc is not None:
                    logger.error(
                        "bus.publish_failed",
                        e=str(exc)
                    )

        task.add_done_callback(on_done)

        # Cancellation of the caller must not interrupt
        # the persistence/enqueue sequence.
        return await asyncio.shield(task)

    async def start(self):
        task = asyncio.create_task(self._start())

        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise

    async def _start(self):
        async with self._lifecycle_lock:
            if self._running or self._listen_loop is not None:
                raise ValueError("Can not start event bus twice")

            try:
                await self._event_log.start()

                if self._on_startup is not None:
                    self._ctx = await self._on_startup()
                    self._context_initialized = True

                self._listen_loop = asyncio.create_task(
                    self._listen()
                )

                # Do not admit publishers until recovery
                # has finished enqueueing persisted events.
                await self._recover()

                self._running = True

            except BaseException:
                self._running = False

                try:
                    await self._cancel_tasks()
                finally:
                    await self._cleanup()

                raise

    async def _cancel_tasks(self):
        if self._listen_loop is not None:
            self._listen_loop.cancel()

            await asyncio.gather(
                self._listen_loop,
                return_exceptions=True
            )

            self._listen_loop = None

        tasks = tuple(self._running_tasks)

        for task in tasks:
            task.cancel()

        await asyncio.gather(
            *tasks,
            return_exceptions=True
        )

        self._running_tasks.clear()

        # Discard in-memory work. Unacknowledged events
        # remain persisted and can be recovered on restart.
        while not self._inbox.empty():
            self._inbox.get_nowait()
            self._inbox.task_done()

    async def _cleanup(self):
        try:
            if (
                self._on_shutdown is not None
                and self._context_initialized
            ):
                await self._on_shutdown(self._ctx)

        finally:
            self._ctx = None
            self._context_initialized = False

            try:
                await self._event_log.stop()

            finally:
                self._semaphore = asyncio.Semaphore(
                    self._max_concurrent_events
                )

                self._queue_slots = asyncio.BoundedSemaphore(
                    self._inbox.maxsize
                )

    async def stop(self):
        task = asyncio.create_task(self._stop())

        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise

    async def _stop(self):
        async with self._lifecycle_lock:
            if not self._running:
                raise ValueError(
                    "Can not stop an event bus you haven't started"
                )

            # Close admission before waiting for publishers.
            self._running = False

            try:
                await asyncio.gather(
                    *tuple(self._publishing_tasks),
                    return_exceptions=True
                )

                # Detect listener failure rather than waiting
                # indefinitely for a queue that cannot drain.
                drain_task = asyncio.create_task(
                    self._inbox.join()
                )

                try:
                    await asyncio.wait(
                        {drain_task, self._listen_loop},
                        return_when=asyncio.FIRST_COMPLETED
                    )

                    if self._listen_loop.done():
                        raise RuntimeError(
                            "Event bus listener terminated unexpectedly"
                        )

                    await drain_task

                finally:
                    if not drain_task.done():
                        drain_task.cancel()

                    await asyncio.gather(
                        drain_task,
                        return_exceptions=True
                    )

                await asyncio.gather(
                    *tuple(self._running_tasks),
                    return_exceptions=True
                )

            finally:
                try:
                    await self._cancel_tasks()
                finally:
                    await self._cleanup()


def connect(bus: TaskQueue) -> Callable:

    async def publisher(event: str, payload: dict) -> str:
        return await bus.publish(event, payload)

    return publisher
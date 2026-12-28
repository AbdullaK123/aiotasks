from asyncio import CancelledError
import asyncio
import uuid
from tenacity import retry, stop_after_attempt, wait_exponential, RetryCallState, RetryError
from collections.abc import Callable
from pydantic import BaseModel, ValidationError
from dataclasses import dataclass
from loguru import logger
from aiotasks.job_log import JobLog
from aiotasks.types import StartupHook, ShutdownHook, JobHandler


@dataclass
class RetryPolicy:
    max_retries: int = 3
    delay_seconds: float = 1.0
    backoff_multiplier: float = 2.0  # 1s, 2s, 4s

@dataclass
class RegisteredJob:
    func: JobHandler
    payload_schema: type[BaseModel]
    retry_policy: RetryPolicy

class TaskQueue[T]:

    def __init__(
        self,
        *,
        job_log: JobLog,
        maxsize: int = 100,
        job_timeout_seconds: float = 5,
        max_concurrent_jobs: int = 10,
        admission_timeout_seconds: float = 5,
        idempotency_key_ttl: float = 24.0 * 60.0 * 60.0
    ):
        if maxsize < 1:
            raise ValueError("maxsize must be positive")

        if max_concurrent_jobs < 1:
            raise ValueError(
                "max_concurrent_jobs must be positive"
            )

        if job_timeout_seconds <= 0:
            raise ValueError(
                "job_timeout_seconds must be positive"
            )

        if admission_timeout_seconds <= 0:
            raise ValueError(
                "admission_timeout_seconds must be positive"
            )

        if idempotency_key_ttl <= 0:
            raise ValueError(
                "idempotency_key_ttl must be positive"
            )

        self._queue = asyncio.Queue(maxsize=maxsize)
        self._max_size = maxsize
        self._max_concurrent_jobs = max_concurrent_jobs
        self._job_timeout_seconds = job_timeout_seconds
        self._admission_timeout_seconds = admission_timeout_seconds
        self._idempotency_key_ttl = idempotency_key_ttl
        self._max_concurrent_jobs = max_concurrent_jobs
        self._semaphore = asyncio.Semaphore(
            max_concurrent_jobs
        )

        # Reserve queue capacity before persisting a job.
        self._queue_slots = asyncio.BoundedSemaphore(maxsize)

        self._lifecycle_lock = asyncio.Lock()

        self._on_startup: StartupHook[T] | None = None
        self._on_shutdown: ShutdownHook[T] | None = None

        self._ctx: T | None = None
        self._context_initialized = False

        self._jobs: dict[str, RegisteredJob] = {}

        self._running = False
        self._consumer_task: asyncio.Task | None = None
        self._cleanup_task: asyncio.Task | None = None

        self._worker_tasks: set[asyncio.Task] = set()
        self._enqueue_tasks: set[asyncio.Task] = set()

        self._job_log = job_log

    @property
    def running(self) -> bool:
        return (
            self._running
            and self._consumer_task is not None
            and not self._consumer_task.done()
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

    def job(
        self,
        name: str,
        payload_schema: type[BaseModel],
        retry_policy: RetryPolicy
    ) -> Callable:

        if retry_policy.max_retries < 1:
            raise ValueError("max_retries must be positive")

        def decorator(func: JobHandler) -> JobHandler:
            if name in self._jobs:
                raise ValueError(
                    "Only one handler per job name is allowed"
                )

            self._jobs[name] = RegisteredJob(
                func=func,
                payload_schema=payload_schema,
                retry_policy=retry_policy
            )

            return func

        return decorator

    async def _on_retry(self, job_id: str, state: RetryCallState):
        await self._job_log.update(
            job_id,
            attempts=state.attempt_number,
            last_error=str(state.outcome.exception())
        )

    async def _run_job(
        self,
        job: RegisteredJob,
        job_id: str,
        job_name: str,
        payload: str
    ):
        try:
            try:
                validated_payload = job.payload_schema.model_validate_json(payload)
            except ValidationError as e:
                await self._job_log.update(job_id, 0, str(e))
                await self._job_log.write_to_deadletter(job_id)
                return

            async def on_retry(state: RetryCallState):
                await self._on_retry(job_id, state)

            async def execute_job():
                async with asyncio.timeout(self._job_timeout_seconds):
                    if self._context_initialized:
                        await job.func(self._ctx, **dict(validated_payload))
                    else:
                        await job.func(**dict(validated_payload))

            retrier = retry(
                stop=stop_after_attempt(job.retry_policy.max_retries),
                wait=wait_exponential(
                    multiplier=job.retry_policy.delay_seconds,
                    exp_base=job.retry_policy.backoff_multiplier
                ),
                before_sleep=on_retry,
            )

            try:
                await retrier(execute_job)()
            except RetryError as e:
                error = str(e.last_attempt.exception())
                await self._job_log.update(
                    job_id, e.last_attempt.attempt_number, error
                )
                await self._job_log.write_to_deadletter(job_id)
                logger.error("task_queue.retries_exhausted", job_name=job_name,
                             job_id=job_id, error=error)
            else:
                await self._job_log.done(job_id)

        except Exception:
            logger.exception("task_queue.job_failed", job_name=job_name,
                             job_id=job_id)
        finally:
            self._semaphore.release()
            self._queue.task_done()

    async def _start_worker(
        self,
        job: RegisteredJob,
        job_id: str,
        job_name: str,
        payload: str
    ):
        # The consumer has already acquired the semaphore.
        task = asyncio.create_task(
            self._run_job(
                job,
                job_id,
                job_name,
                payload
            )
        )

        self._worker_tasks.add(task)
        task.add_done_callback(self._worker_tasks.discard)

    async def _handle_cleanup(self):
        try:
            await self._job_log.cleanup_expired_keys(self._idempotency_key_ttl)
        except Exception:
            logger.exception("task_queue.cleanup_loop.error")

    async def _cleanup_loop(self):
        while True:
            await self._handle_cleanup()
            await asyncio.sleep(self._idempotency_key_ttl)

    async def _consume(self):
        while True:
            # Acquire execution capacity before removing work
            # from the queue.
            await self._semaphore.acquire()

            try:
                job_id, job_name, payload = await self._queue.get()
            except BaseException:
                self._semaphore.release()
                raise

            self._queue_slots.release()

            job = self._jobs.get(job_name)

            if job is not None:
                await self._start_worker(
                    job,
                    job_id,
                    job_name,
                    payload
                )

            else:
                logger.error(
                    "task_queue.unregistered_job",
                    job_name=job_name,
                    job_id=job_id
                )

                try:
                    await self._job_log.update(job_id, 0, "Unregistered job")
                    await self._job_log.write_to_deadletter(job_id)
                except Exception:
                    logger.exception(
                        "task_queue.job_log_failure",
                        job_id=job_id
                    )
                finally:
                    self._semaphore.release()
                    self._queue.task_done()

    async def _recover(self):
        # Recovered jobs use the same bounded queue as new jobs.
        async for job_id, job_name, payload in self._job_log.recover():
            await self._queue_slots.acquire()

            self._queue.put_nowait(
                (job_id, job_name, payload)
            )

    async def _replay_deadletter(
        self,
        job_id: str
    ):

        async with asyncio.timeout(
            self._admission_timeout_seconds
        ):
            await self._queue_slots.acquire()
        
        enqueued = False

        try:
            if self._consumer_task is None or self._consumer_task.done():
                raise RuntimeError("Task queue consumer is unavailable")

            result = await self._job_log.replay_deadletter(job_id)

            if result is None:
                raise LookupError("Job not found")

            job_id, job_name, payload = result

            self._queue.put_nowait(
                (job_id, job_name, payload)
            )

            enqueued = True

            return job_id

        finally:
            if not enqueued:
                self._queue_slots.release()


    async def _enqueue(
        self, 
        job_name: str, 
        payload: str,
        idempotency_key: str | None = None
    ) -> str:

        if (
            (idempotency_key is not None) 
            and ((stored := await self._job_log.get_job_id(idempotency_key)) is not None)
        ):
            return stored

        async with asyncio.timeout(
            self._admission_timeout_seconds
        ):
            await self._queue_slots.acquire()

        enqueued = False

        try:
            if self._consumer_task is None or self._consumer_task.done():
                raise RuntimeError("Task queue consumer is unavailable")
                
            job_id = uuid.uuid4().hex

            if idempotency_key is not None:
                stored = await self._job_log.write(
                    job_id=job_id,
                    job_name=job_name,
                    payload=payload,
                    idempotency_key=idempotency_key
                )
                if job_id != stored:
                    return stored
            else:
                await self._job_log.write(
                    job_id=job_id,
                    job_name=job_name,
                    payload=payload,
                )

            self._queue.put_nowait(
                (job_id, job_name, payload)
            )

            enqueued = True

            return job_id

        finally:
            if not enqueued:
                self._queue_slots.release()

    async def replay_deadletter(self, job_id: str) -> str:

        if not self.running:
            raise ValueError(
                "Can not replay deadletter jobs on a queue that is not running"
            )

        # Prevent handlers from waiting for capacity in their
        # own queue while occupying its execution capacity.
        if asyncio.current_task() in self._worker_tasks:
            raise RuntimeError(
                "Handlers can not replay dead letter jobs on their own task queue"
            )


        task = asyncio.create_task(
            self._replay_deadletter(job_id)
        )

        self._enqueue_tasks.add(task)

        def on_done(task: asyncio.Task):
            self._enqueue_tasks.discard(task)

            if not task.cancelled():
                exc = task.exception()
                if exc is not None:
                    logger.error(
                        "task_queue.replay_dead_letter_failed",
                        e=str(exc)
                    )

        task.add_done_callback(on_done)

        # Cancellation of the caller must not interrupt
        # the persistence/enqueue sequence.
        return await asyncio.shield(task)      

    async def enqueue(
        self, 
        job_name: str, 
        payload: dict,
        idempotency_key: str | None = None
    ) -> str:

        if not self.running:
            raise ValueError(
                "Can not enqueue jobs on a queue that is not running"
            )

        # Prevent handlers from waiting for capacity in their
        # own queue while occupying its execution capacity.
        if asyncio.current_task() in self._worker_tasks:
            raise RuntimeError(
                "Handlers can not enqueue jobs on their own task queue"
            )

        job = self._jobs.get(job_name)

        if job is None:
            raise ValueError(f"Unregistered job: {job_name}")

        # Validate and serialize before admitting the job.
        # The persisted and queued payloads are identical.
        snapshot = (
            job.payload_schema
            .model_validate(payload)
            .model_dump_json(round_trip=True)
        )

        task = asyncio.create_task(
            self._enqueue(job_name, snapshot, idempotency_key)
        )

        self._enqueue_tasks.add(task)

        def on_done(task: asyncio.Task):
            self._enqueue_tasks.discard(task)

            if not task.cancelled():
                exc = task.exception()
                if exc is not None:
                    logger.error(
                        "task_queue.enqueue_failed",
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

            if not self._job_log.running:
                raise RuntimeError("Can not start a task queue with an uninitialized log")

            if self._running or self._consumer_task is not None:
                raise ValueError("Can not start task queue twice")

            try:
                if self._on_startup is not None:
                    self._ctx = await self._on_startup()
                    self._context_initialized = True

                self._consumer_task = asyncio.create_task(
                    self._consume()
                )
                self._cleanup_task = asyncio.create_task(
                    self._cleanup_loop()
                )

                # Do not admit producers until recovery
                # has finished enqueueing persisted jobs.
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

        if self._cleanup_task is not None:
            self._cleanup_task.cancel()

            await asyncio.gather(
                self._cleanup_task,
                return_exceptions=True
            )

            self._cleanup_task = None

        if self._consumer_task is not None:
            self._consumer_task.cancel()

            await asyncio.gather(
                self._consumer_task,
                return_exceptions=True
            )

            self._consumer_task = None

        tasks = tuple(self._worker_tasks)

        for task in tasks:
            task.cancel()

        await asyncio.gather(
            *tasks,
            return_exceptions=True
        )

        self._worker_tasks.clear()

        # Discard in-memory work. Unacknowledged jobs
        # remain persisted and can be recovered on restart.
        while not self._queue.empty():
            self._queue.get_nowait()
            self._queue.task_done()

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
            self._queue_slots = asyncio.BoundedSemaphore(self._max_size)
            self._semaphore = asyncio.Semaphore(self._max_concurrent_jobs)
                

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
                    "Can not stop a task queue you haven't started"
                )

            # Close admission before waiting for producers.
            self._running = False

            try:
                await asyncio.gather(
                    *tuple(self._enqueue_tasks),
                    return_exceptions=True
                )

                # Detect consumer failure rather than waiting
                # indefinitely for a queue that cannot drain.
                drain_task = asyncio.create_task(
                    self._queue.join()
                )

                try:
                    await asyncio.wait(
                        {drain_task, self._consumer_task},
                        return_when=asyncio.FIRST_COMPLETED
                    )

                    if self._consumer_task.done():
                        raise RuntimeError(
                            "Task queue consumer terminated unexpectedly"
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
                    *tuple(self._worker_tasks),
                    return_exceptions=True
                )

            finally:
                try:
                    await self._cancel_tasks()
                finally:
                    await self._cleanup()


def create_producer(queue: TaskQueue) -> Callable:

    async def producer(
        job_name: str, 
        payload: dict,
        idempotency_key: str | None = None
    ) -> str:
        return await queue.enqueue(job_name, payload, idempotency_key)

    return producer

def create_deadletter_replayer(queue: TaskQueue) -> Callable:

    async def replayer(job_id: str) -> str:
        return await queue.replay_deadletter(job_id)

    return replayer

# aiotasks

A small background task queue for `asyncio`. It runs inside your process and stores jobs in SQLite, so pending work survives a crash or restart.

- **Durable:** `enqueue()` returns only after the job is on disk.
- **Typed:** Pydantic validates every payload.
- **Retries:** exponential backoff, set per job name.
- **Dead letters:** jobs that exhaust their attempts move to a separate table. You can replay them.
- **Bounded:** limits on queue size and concurrency give you backpressure.

It needs no broker and no separate worker process.

It also includes small in-memory building blocks. They store nothing on disk.

| Need | Use |
|---|---|
| Work that must survive a restart | [`TaskQueue`](#quick-start) |
| Work on a timer | [`TaskRunner`](#repeating-tasks) |
| A typed message queue between tasks | [`Inbox`](#inboxes) |
| A long-running worker that reads its own messages | [`VirtualThread`](#virtual-threads) |
| A worker with private state that handles one message at a time | [`Actor`](#actors) |

## Install

Requires Python 3.14 or later. From a clone of this repository:

```sh
uv pip install .
```

## Quick start

```python
import asyncio

from pydantic import BaseModel

from aiotasks import RetryPolicy, SqliteJobLog, TaskQueue


class WelcomeEmail(BaseModel):
    address: str
    name: str


job_log = SqliteJobLog("tasks.db")
queue = TaskQueue(job_log=job_log)


@queue.job("email.welcome", WelcomeEmail, RetryPolicy(max_retries=3))
async def send_welcome(address: str, name: str):
    print(f"Sending welcome email to {name} <{address}>")


async def main():
    await job_log.start()
    try:
        await queue.start()
        try:
            await queue.enqueue(
                "email.welcome",
                {"address": "ada@example.com", "name": "Ada"},
            )
        finally:
            await queue.stop()  # waits for queued work to finish
    finally:
        await job_log.stop()


asyncio.run(main())
```

Handlers receive the payload fields as keyword arguments. Each job name has exactly one handler.

## Job logs

The job log stores the queue's jobs, dead letters, and idempotency keys. You create it and pass it to the queue. `SqliteJobLog` stores them in a SQLite file.

**You own the log's lifecycle.** The queue never starts or stops it.

- **Start the log first.** `queue.start()` raises `RuntimeError` if the log is not running.
- **Stop the log last.** `queue.stop()` leaves the log open.
- **Give each queue its own log.** On start, a queue recovers every stored job. Two queues on one log both recover the same jobs, so a job can run twice. A queue without a handler for a job name moves that job to the dead letters.

### Other backends

`JobLog` is a `typing.Protocol`. Any class with the same methods works, for example one that uses Postgres. It needs:

| Method | Does |
|---|---|
| `running` (property) | `True` between `start()` and `stop()`. |
| `start()`, `stop()` | Open and close the storage. |
| `write(job_id, job_name, payload, idempotency_key=None)` | Stores a job and returns its id. With a key that is already stored, it stores nothing and returns the original job id. The key check and the insert must be atomic. |
| `get_job_id(idempotency_key)` | Returns the job id stored for a key, or `None`. |
| `cleanup_expired_keys(ttl)` | Deletes keys older than `ttl` seconds. |
| `update(job_id, attempts, last_error)` | Records a failed attempt. |
| `done(job_id)` | Deletes a finished job. |
| `write_to_deadletter(job_id)` | Moves a job to the dead letters, atomically. |
| `replay_deadletter(job_id)` | Moves a dead letter back to the jobs, atomically. Returns `(job_id, job_name, payload)`, or `None` if there is no such dead letter. |
| `recover()` | Yields `(job_id, job_name, payload)` for every stored job. |

`recover()` is a plain `def` in the protocol that returns an `AsyncIterator`. In your class, write it as an async generator: an `async def` that uses `yield`.

## Shared resources

Use the startup and shutdown hooks for things like HTTP clients or connection pools. If you register a startup hook, its return value becomes the first argument of every handler.

```python
@queue.on_startup
async def open_client():
    return httpx.AsyncClient()


@queue.on_shutdown
async def close_client(client):
    await client.aclose()


@queue.job("email.welcome", WelcomeEmail, RetryPolicy())
async def send_welcome(client, address: str, name: str):
    await client.post("https://mail.example.com/send", json={"to": address})
```

Register the startup hook before the shutdown hook.

## Enqueueing

`enqueue(job_name, payload)` returns the job ID. It does not wait for the handler to run.

`create_producer(queue)` returns a plain `enqueue` function. Pass it to code that should add jobs but not control the queue:

```python
enqueue = create_producer(queue)
await enqueue("email.welcome", {"address": "ada@example.com", "name": "Ada"})
```

`enqueue()` raises:

| Exception | Cause |
|---|---|
| `ValueError` | The queue is not running, or the job name has no handler. |
| `pydantic.ValidationError` | The payload does not match the schema. |
| `TimeoutError` | The queue stayed full for `admission_timeout_seconds`. |
| `RuntimeError` | A handler enqueued on its own queue, or the consumer has stopped. |

### Idempotency keys

Pass `idempotency_key` to make a retried `enqueue()` safe:

```python
job_id = await queue.enqueue(
    "email.welcome",
    {"address": "ada@example.com", "name": "Ada"},
    idempotency_key="signup-1234",
)
```

The first call with a key stores the job. Every later call with the same key returns the **original job ID** and stores nothing. The second job never runs.

- **The key outlives the job.** A duplicate is caught while the job waits, after it succeeds, after it becomes a dead letter, and after a restart.
- **Racing calls are safe.** If several calls with one key arrive at once, exactly one stores a job. All of them get its ID.
- **A duplicate needs no queue space.** It returns its ID even when the queue is full.
- **The payload of a duplicate is ignored.** The original payload is the one that runs.
- **A rejected call does not use up the key.** If validation fails, you can retry with the same key.
- **Keys expire.** A key blocks duplicates for at least `idempotency_key_ttl` seconds, 24 hours by default. A cleanup task deletes expired keys at `start()` and then once per TTL, so a key can live up to twice the TTL. Once its key is deleted, the same key creates a new job.
- **Keys stop duplicate enqueues, not duplicate runs.** Delivery is still [at least once](#delivery-guarantees). If the process dies after a handler finishes but before the job is removed, the handler runs again. Keep handlers idempotent.

`create_producer(queue)` passes `idempotency_key` through.

#### Example: an outbox poller

An API process writes pending work to an `outbox` table in its own database. A worker process polls that table with a `TaskRunner` task and hands each row to the queue. The two processes share only the outbox database.

```python
@runner.task("outbox", interval=1)
async def poll_outbox(db):
    for row in await db.fetch_unsent_outbox_rows():
        await queue.enqueue(row.job_name, row.payload, idempotency_key=str(row.id))
        await db.mark_outbox_row_sent(row.id)
```

Enqueue first, then mark the row. If the worker crashes between the two steps, the next poll enqueues the row again, and the key turns that into a no-op. The other order loses the job.

Set `idempotency_key_ttl` longer than the longest outage you expect. A row left unmarked by a crash must still be caught when the worker comes back.

## Configuration

`TaskQueue` takes keyword arguments only:

| Option | Default | Meaning |
|---|---|---|
| `job_log` | required | A started [job log](#job-logs). |
| `maxsize` | `100` | Most jobs waiting in memory. |
| `max_concurrent_jobs` | `10` | Most jobs running at once. |
| `job_timeout_seconds` | `5` | Time limit for each attempt. |
| `admission_timeout_seconds` | `5` | How long `enqueue()` waits for space. |
| `idempotency_key_ttl` | `86400` (24 hours) | How long a key blocks duplicates, in seconds. |

`RetryPolicy`:

| Option | Default | Meaning |
|---|---|---|
| `max_retries` | `3` | Total attempts, **including the first**. |
| `delay_seconds` | `1.0` | Wait before the second attempt. |
| `backoff_multiplier` | `2.0` | Growth factor for each later wait. |

With the defaults, a job gets three attempts, with waits of 1s and 2s between them.

## Delivery guarantees

**Delivery is at least once.** A job stays in the database until its handler succeeds or it becomes a dead letter. If the process dies after a handler finishes but before the job is removed, the handler runs again on the next start. Make handlers idempotent.

- **Order is not guaranteed.** Handlers run concurrently, and retries delay some jobs.
- **Attempts restart after a crash.** A recovered job gets its full number of attempts again.
- **`start()` recovers first.** It loads all stored jobs into the queue before it accepts new ones. With a large backlog, it can take a while.
- **`stop()` drains.** It waits for all queued jobs, including their retries, with no overall time limit.
- **Use one queue per database file.** Two queues on the same file, in one process or in two, can both run the same stored jobs. In a FastAPI app, do not use `uvicorn --workers 4`: each worker is a separate process with its own queue. Run a single worker.
- **Timeouts need `await`.** A handler that blocks the event loop cannot be timed out.

## Dead letters

A job moves to the `dead_letters` table when:

- it fails on its last attempt,
- its stored payload no longer matches the schema, or
- its job name no longer has a handler.

Inspect the table with SQL:

```sql
SELECT id, job_name, payload, error, attempts, datetime(died_at, 'unixepoch')
FROM dead_letters
ORDER BY died_at DESC;
```

### Replay

After you fix the cause, put a dead letter back on the queue with its ID:

```python
job_id = await queue.replay_deadletter("3f2a9c...")
```

Replay moves the row from `dead_letters` back to `jobs` in one transaction, then queues it. The job keeps its ID and payload. It gets a fresh set of attempts. If it fails again, it returns to `dead_letters` with the new error.

`create_deadletter_replayer(queue)` returns a plain `replay` function. Pass it to code that should replay but not control the queue, such as an admin endpoint:

```python
replay = create_deadletter_replayer(queue)
await replay("3f2a9c...")
```

`replay_deadletter()` raises:

| Exception | Cause |
|---|---|
| `ValueError` | The queue is not running. The row stays in `dead_letters`. |
| `LookupError` | The ID is not in `dead_letters`. It is wrong, or it was already replayed. |
| `TimeoutError` | The queue stayed full for `admission_timeout_seconds`. The row stays in `dead_letters`. |
| `RuntimeError` | A handler replayed on its own queue, or the consumer has stopped. |

- **Replay is safe to repeat.** Replaying the same ID twice, or from two places at once, runs the job once. Every call after the first raises `LookupError`.
- **Replay is crash-safe.** If the process dies after the move, the next `start()` recovers the job from `jobs`.
- **`stop()` waits for replays** that have already started.
- **A cancelled caller does not cancel the replay.** It finishes in the background.

## Repeating tasks

`TaskRunner` runs background tasks on a timer, such as a cache refresh or an hourly sync. It is separate from `TaskQueue` and stores nothing on disk.

```python
import asyncio

from aiotasks import TaskRunner

runner = TaskRunner()


@runner.task("refresh-cache", interval=60)
async def refresh_cache():
    print("Refreshing cache")


@runner.task("warm-up")
async def warm_up():
    print("Runs once, at startup")


async def main():
    await runner.start()
    try:
        await asyncio.sleep(300)  # your app runs here
    finally:
        await runner.stop()


asyncio.run(main())
```

- **`interval` is in seconds.** It must be positive. Without it, the task runs once per `start()`.
- **The first run is immediate.** The wait begins when a run finishes, so runs of one task never overlap.
- **A failed run is logged.** A repeating task tries again after its interval. There is no retry policy.
- **There is no time limit on a run.** A task that hangs never reaches its next run.
- **`stop()` cancels running tasks.** Unlike `TaskQueue`, it does not wait for them to finish their work.
- **Task names must be unique.**

`TaskRunner` has the same `on_startup` and `on_shutdown` hooks as `TaskQueue`, and passes the startup result to every task as its first argument. Here, the startup hook must not return `None`. An error in the shutdown hook is logged, not raised.

## Inboxes

An `Inbox` is a typed message queue in memory, with a size limit. Producers send to it. One consumer reads from it.

```python
import asyncio

from aiotasks import Inbox, create_inbox_publisher


async def main():
    inbox = Inbox[str](maxsize=10)
    send = create_inbox_publisher(inbox)

    await send("hello")
    await send("world")
    inbox.close()

    async for message in inbox:
        print(message)  # hello, then world


asyncio.run(main())
```

**Sending.** `Inbox` has no send method. `create_inbox_publisher(inbox)` returns a `send(message, timeout=None)` function. Give it to producers: they can send, but they cannot read or close the inbox.

- When the inbox is full, `send` waits for space. After `timeout` seconds, it raises `TimeoutError`.
- Sending to a closed inbox raises `InboxClosedError`.

**Receiving:**

| Method | What it does |
|---|---|
| `await receive(timeout=None)` | Waits for one message. Raises `TimeoutError` after `timeout` seconds. |
| `receive_nowait()` | Returns one message now. Raises `asyncio.QueueEmpty` if there is none. |
| `await receive_batch(size, timeout=None)` | Waits for one message, then adds up to `size - 1` more that are already waiting. |
| `async for message in inbox` | Gives each message. Ends when the inbox is closed and empty. |
| `async for batch in inbox.batches(size)` | Same, in lists of up to `size` messages. |
| `drain()` | Takes all waiting messages without waiting. |

**Closing.** `close()` stops new sends. Readers still get the messages that are already waiting. After the last one, `receive()` raises `InboxClosedError` and loops end.

`pending` is the number of waiting messages. `empty` and `closed` are booleans.

## Virtual threads

A `VirtualThread` is a definition for a long-running task with its own inbox. `spawn()` starts a new instance of it. You can spawn as many instances as you need while the app runs.

```python
import asyncio

from aiotasks import Inbox, VirtualThread

counter = VirtualThread[dict, int]()


@counter.on_startup
async def open_state():
    return {"total": 0}


@counter.on_shutdown
async def report(state):
    print("total:", state["total"])


@counter.handler
async def count(state, inbox: Inbox[int]):
    async for number in inbox:
        state["total"] += number


async def main():
    worker = await counter.spawn("counter-1")
    for n in range(5):
        await worker.send(n)
    await worker.stop()  # prints "total: 10"


asyncio.run(main())
```

The handler gets the context and the inbox. It decides how to read: one message at a time, in batches, or with a timeout. To end the thread, return from the handler.

`spawn(name, inbox_size=100)` returns a handle:

| Member | What it does |
|---|---|
| `await send(message, timeout=None)` | Puts a message in the thread's inbox. Waits while the inbox is full. |
| `await stop(grace_period=5.0)` | Closes the inbox and waits for the thread to end. If the handler still runs after `grace_period` seconds, `stop()` cancels it. |
| `await join()` | Waits for the thread to end, but does not stop it. |
| `name` | The name given to `spawn()`. |
| `running` | `True` until the thread ends or starts to stop. |
| `ended` | `True` after the thread and its shutdown hook are done. |
| `crashed`, `error` | Set when the handler raised an exception. |
| `shutdown_error` | Set when the shutdown hook raised an exception. |

- **Each spawn gets its own context.** `spawn()` calls the startup hook once per instance. Without a startup hook, the context is `None`. The startup hook must not return `None`.
- **Register the startup hook before the shutdown hook.**
- **The shutdown hook always runs** when the thread ends: by return, `stop()`, crash, or cancel. An error in it is logged, not raised.
- **Messages left in the inbox when the thread ends are dropped.**
- **A crash is logged.** After a crash, `send()` raises `RuntimeError`, with the handler's exception as its cause.
- **`send()` after `stop()` raises `RuntimeError`.** Calling `stop()` twice is safe.
- **A handle cannot restart.** Spawn a new instance.
- **A thread cannot `stop()` or `join()` itself.** That raises `RuntimeError`. To end from inside, return from the handler.
- **One handler per definition.** A second `@handler` raises `ValueError`.

## Actors

An `Actor` is a virtual thread that handles one message at a time. You write a handler for a single message. The actor runs the read loop for you.

```python
import asyncio

from aiotasks import Actor

account = Actor[dict, int]()


@account.on_startup
async def open_account():
    return {"balance": 0}


@account.handler
async def deposit(state, amount: int):
    if amount <= 0:
        raise ValueError("Deposit must be positive")
    state["balance"] += amount


async def main():
    alice = await account.spawn("account-alice")
    await alice.send(50)
    await alice.send(-10)  # logged, then skipped
    await alice.send(25)
    await alice.stop()


asyncio.run(main())
```

- **One message at a time, in order.** The handler never runs twice at once for the same actor. The context needs no lock.
- **A failed message does not stop the actor.** The error is logged with the actor's name. The actor goes on to the next message.
- **Changes are not rolled back.** If the handler changes the context and then raises, the change stays.
- **`stop()` handles waiting messages first**, within the grace period.
- **`spawn()` returns the same handle** as a virtual thread, with the same hooks and rules.
- **One handler per actor.** A second `@handler` raises `ValueError`.

## Development

```sh
uv sync
uv run pytest
```

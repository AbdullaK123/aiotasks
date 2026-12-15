# aiotasks

A small background task queue for `asyncio`. It runs inside your process and stores events in SQLite, so pending work survives a crash or restart.

- **Durable:** `publish()` returns only after the event is on disk.
- **Typed:** Pydantic validates every payload.
- **Retries:** exponential backoff, set per event type.
- **Dead letters:** events that exhaust their attempts move to a separate table.
- **Bounded:** limits on queue size and concurrency give you backpressure.

It needs no broker and no separate worker process.

It also includes `TaskRunner`, a small runner for [repeating tasks](#repeating-tasks).

## Install

Requires Python 3.14 or later. From a clone of this repository:

```sh
uv pip install .
```

## Quick start

```python
import asyncio

from pydantic import BaseModel

from aiotasks import RetryPolicy, TaskQueue


class WelcomeEmail(BaseModel):
    address: str
    name: str


queue = TaskQueue(db_path="tasks.db")


@queue.on("email.welcome", WelcomeEmail, RetryPolicy(max_retries=3))
async def send_welcome(address: str, name: str):
    print(f"Sending welcome email to {name} <{address}>")


async def main():
    await queue.start()
    try:
        await queue.publish(
            "email.welcome",
            {"address": "ada@example.com", "name": "Ada"},
        )
    finally:
        await queue.stop()  # waits for queued work to finish


asyncio.run(main())
```

Handlers receive the payload fields as keyword arguments. Each event name has exactly one handler.

## Shared resources

Use the startup and shutdown hooks for things like HTTP clients or connection pools. If you register a startup hook, its return value becomes the first argument of every handler.

```python
@queue.on_startup
async def open_client():
    return httpx.AsyncClient()


@queue.on_shutdown
async def close_client(client):
    await client.aclose()


@queue.on("email.welcome", WelcomeEmail, RetryPolicy())
async def send_welcome(client, address: str, name: str):
    await client.post("https://mail.example.com/send", json={"to": address})
```

Register the startup hook before the shutdown hook.

## Publishing

`publish(event, payload)` returns the event ID. It does not wait for the handler to run.

`connect(queue)` returns a plain `publish` function. Pass it to code that should publish but not control the queue:

```python
publish = connect(queue)
await publish("email.welcome", {"address": "ada@example.com", "name": "Ada"})
```

`publish()` raises:

| Exception | Cause |
|---|---|
| `ValueError` | The queue is not running, or the event has no handler. |
| `pydantic.ValidationError` | The payload does not match the schema. |
| `TimeoutError` | The queue stayed full for `admission_timeout_seconds`. |
| `RuntimeError` | A handler published to its own queue, or the listener has stopped. |

## Configuration

`TaskQueue` takes keyword arguments only:

| Option | Default | Meaning |
|---|---|---|
| `db_path` | required | Path to the SQLite file. |
| `maxsize` | `100` | Most events waiting in memory. |
| `max_concurrent_events` | `10` | Most handlers running at once. |
| `handler_timeout_seconds` | `5` | Time limit for each attempt. |
| `admission_timeout_seconds` | `5` | How long `publish()` waits for space. |

`RetryPolicy`:

| Option | Default | Meaning |
|---|---|---|
| `max_retries` | `3` | Total attempts, **including the first**. |
| `delay_seconds` | `1.0` | Wait before the second attempt. |
| `backoff_multiplier` | `2.0` | Growth factor for each later wait. |

With the defaults, an event gets three attempts, with waits of 1s and 2s between them.

## Delivery guarantees

**Delivery is at least once.** An event stays in the database until its handler succeeds or it becomes a dead letter. If the process dies after a handler finishes but before the event is removed, the handler runs again on the next start. Make handlers idempotent.

- **Order is not guaranteed.** Handlers run concurrently, and retries delay some events.
- **Attempts restart after a crash.** A recovered event gets its full number of attempts again.
- **`start()` recovers first.** It loads all stored events into the queue before it accepts new ones. With a large backlog, it can take a while.
- **`stop()` drains.** It waits for all queued events, including their retries, with no overall time limit.
- **Use one process per database file.** Two queues on the same file can both run the same stored events. In a FastAPI app, do not use `uvicorn --workers 4`: each worker is a separate process with its own queue. Run a single worker.
- **Timeouts need `await`.** A handler that blocks the event loop cannot be timed out.

## Dead letters

An event moves to the `dead_letters` table when:

- it fails on its last attempt,
- its stored payload no longer matches the schema, or
- its event name no longer has a handler.

There is no replay API. Inspect the table with SQL:

```sql
SELECT id, event, payload, error, attempts, datetime(died_at, 'unixepoch')
FROM dead_letters
ORDER BY died_at DESC;
```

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

## Development

```sh
uv sync
uv run pytest
```

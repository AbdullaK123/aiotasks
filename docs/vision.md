# aiotasks — Asynchronous Application Runtime

## Design Philosophy

`aiotasks` provides composable, high-level primitives for building asynchronous, stateful, message-driven applications.

Rather than requiring developers to manually manage asyncio tasks, queues, futures, cancellation, and resource lifetimes, the library exposes abstractions centered around:

- Execution contexts.
- Typed state.
- Typed messaging.
- Resource ownership.
- Lifecycle management.
- Composition.
- Controlled computation.

Asyncio provides the underlying execution machinery but remains an internal implementation detail. Developers should not need to interact directly with asyncio primitives to use the library.

The library is framework-agnostic and makes no assumptions about whether it is powering an HTTP server, desktop application, data pipeline, autonomous agent, or distributed application.

---

# 1. Inbox

## Pitch

An `Inbox` is a typed, receive-only messaging abstraction that belongs to an execution context.

It abstracts away the underlying message queue and provides ergonomic methods for consuming messages individually, in batches, or with timeouts.

The owner of an inbox consumes messages. External components send messages through the execution context's public `.send()` method.

The underlying queue is never exposed.

## API

```python
from aiotasks import Inbox
```

### Receive a message

```python
message = await inbox.receive()
```

### Receive with a timeout

```python
from aiotasks import ReceiveTimeout

try:
    message = await inbox.receive(timeout=30)
except ReceiveTimeout:
    await perform_maintenance()
```

### Receive a batch

```python
messages = await inbox.receive_batch(
    max_size=100,
    timeout=5,
)
```

Batch reception waits for the first message and then collects additional messages until the maximum batch size is reached or the collection timeout expires.

### Asynchronous iteration

```python
async for message in inbox:
    await process(message)
```

### Batch iteration

```python
async for batch in inbox.batches(
    max_size=100,
    timeout=5,
):
    await process_batch(batch)
```

### Additional proposed capabilities

| API | Responsibility |
|---|---|
| `receive()` | Receive the next message |
| `receive_nowait()` | Receive without waiting |
| `receive_batch()` | Collect a batch of messages |
| `batches()` | Asynchronously iterate over batches |
| `drain()` | Retrieve currently buffered messages |
| `pending` | Number of buffered messages |
| `empty` | Whether the inbox is empty |
| `closed` | Whether the inbox is closed |

## Messaging Contracts

- The inbox is typed.
- The inbox is receive-only.
- External components cannot directly modify the underlying message buffer.
- Messages are consumed in FIFO order by default.
- The runtime owns inbox creation, closure, and disposal.
- Bounded inboxes provide backpressure.
- Graceful inbox closure allows buffered messages to be consumed before asynchronous iteration terminates.
- Receiving a message does not imply successful processing.
- In-memory inboxes do not provide durable delivery guarantees.

---

# 2. VirtualThread

## Pitch

A `VirtualThread` is an independently managed asynchronous execution context with:

- A typed context.
- A typed inbox.
- A startup hook.
- A shutdown hook.
- A developer-controlled execution loop.
- A public messaging interface.
- A managed lifetime.

Conceptually, a virtual thread is a coroutine with a backpack and a mailbox.

The context is its backpack: it contains the resources and state that the coroutine carries throughout its lifetime.

The inbox is its mailbox: it allows external components to communicate with the running coroutine.

A virtual thread does not prescribe how its handler executes. The handler can run indefinitely, terminate naturally, consume messages, perform periodic work, or ignore its inbox entirely.

The developer owns the execution loop.

## API

```python
from dataclasses import dataclass
from aiotasks import VirtualThread, Inbox


@dataclass
class CacheContext:
    cache: dict[str, str]


@dataclass(frozen=True)
class Invalidate:
    key: str


cache_thread = VirtualThread[CacheContext, Invalidate]()
```

### Startup

The startup hook constructs the typed context.

```python
@cache_thread.startup
async def startup() -> CacheContext:
    return CacheContext(cache={})
```

### Handler

The handler receives the context and the entire inbox.

It is invoked once per successful startup.

```python
@cache_thread.handler
async def handler(
    ctx: CacheContext,
    inbox: Inbox[Invalidate],
) -> None:
    async for message in inbox:
        ctx.cache.pop(message.key, None)
```

### Shutdown

The shutdown hook receives the context constructed during startup.

```python
@cache_thread.shutdown
async def shutdown(ctx: CacheContext) -> None:
    ctx.cache.clear()
```

### Lifecycle and messaging

```python
await cache_thread.start()

await cache_thread.send(
    Invalidate(key="user:123")
)

await cache_thread.stop()
```

The `.send()` method places a typed message into the virtual thread's internal inbox.

The caller does not need access to the inbox or the underlying queue.

## Example: Batch Database Writer

```python
writer = VirtualThread[WriterContext, AuditEvent]()


@writer.handler
async def handler(
    ctx: WriterContext,
    inbox: Inbox[AuditEvent],
) -> None:
    async for batch in inbox.batches(
        max_size=500,
        timeout=5,
    ):
        await ctx.repository.insert_many(batch)
```

The virtual thread owns its message consumption strategy.

It decides when to consume messages, how many to consume, and how to process them.

## Example: Virtual Thread Without Messaging

An inbox is available to every virtual thread, but using it is optional.

```python
from typing import Never

monitor = VirtualThread[MonitorContext, Never]()


@monitor.handler
async def handler(
    ctx: MonitorContext,
    inbox: Inbox[Never],
) -> None:
    while True:
        await ctx.check_health()
        await ctx.wait_for_next_check()
```

The `Never` type indicates that the virtual thread does not accept any valid message payloads.

## Example: Dynamically Configurable Service

Virtual threads can receive messages that change their behavior while they are running.

```python
@dataclass(frozen=True)
class Pause:
    pass


@dataclass(frozen=True)
class Resume:
    pass


@dataclass(frozen=True)
class ChangeInterval:
    seconds: float


@dataclass(frozen=True)
class RunImmediately:
    pass


type SchedulerMessage = (
    Pause
    | Resume
    | ChangeInterval
    | RunImmediately
)
```

```python
@dataclass
class SchedulerContext:
    interval: float = 60
    paused: bool = False


scheduler = VirtualThread[
    SchedulerContext,
    SchedulerMessage,
]()
```

```python
@scheduler.startup
async def startup() -> SchedulerContext:
    return SchedulerContext()
```

```python
@scheduler.handler
async def handler(
    ctx: SchedulerContext,
    inbox: Inbox[SchedulerMessage],
) -> None:
    while True:
        try:
            message = await inbox.receive(
                timeout=None if ctx.paused else ctx.interval
            )

        except ReceiveTimeout:
            await perform_scheduled_work()
            continue

        match message:
            case Pause():
                ctx.paused = True

            case Resume():
                ctx.paused = False

            case ChangeInterval(seconds):
                ctx.interval = seconds

            case RunImmediately():
                await perform_scheduled_work()
```

External components can dynamically control the scheduler.

```python
await scheduler.send(Pause())
await scheduler.send(ChangeInterval(seconds=300))
await scheduler.send(Resume())
await scheduler.send(RunImmediately())
```

The scheduler does not need to be restarted or have its context directly manipulated.

This example uses an inactivity-based interval. A fixed-rate scheduler would maintain explicit execution deadlines.

## Use Cases

- Kafka consumers.
- Batch database writers.
- Persistent AI agents.
- User-specific schedulers.
- Cache managers.
- WebSocket connections.
- SSE connections.
- Health monitors.
- Outbox consumers.
- Background application services.
- Finite request-scoped execution contexts.

---

# 3. Actor

## Pitch

An `Actor` is a specialized execution context that processes typed messages sequentially while maintaining a persistent typed context.

An actor has the same fundamental lifecycle and messaging capabilities as a virtual thread.

The difference is ownership of the execution loop.

A virtual thread receives its entire inbox and controls how messages are consumed.

An actor receives only the current message. The runtime owns the inbox and the message consumption loop.

The developer implements message handling rather than message consumption.

## API

```python
from aiotasks import Actor


@dataclass
class CounterContext:
    value: int = 0


@dataclass(frozen=True)
class Increment:
    amount: int


@dataclass(frozen=True)
class Decrement:
    amount: int


@dataclass(frozen=True)
class Reset:
    pass


type CounterMessage = Increment | Decrement | Reset
```

```python
counter = Actor[CounterContext, CounterMessage]()
```

### Startup

```python
@counter.startup
async def startup() -> CounterContext:
    return CounterContext()
```

### Handler

The handler receives the persistent context and exactly one message.

```python
@counter.handler
async def handler(
    ctx: CounterContext,
    message: CounterMessage,
) -> None:
    match message:
        case Increment(amount):
            ctx.value += amount

        case Decrement(amount):
            ctx.value -= amount

        case Reset():
            ctx.value = 0
```

### Shutdown

```python
@counter.shutdown
async def shutdown(ctx: CounterContext) -> None:
    print(f"Final value: {ctx.value}")
```

### Lifecycle and messaging

```python
await counter.start()

await counter.send(Increment(10))
await counter.send(Decrement(3))
await counter.send(Reset())

await counter.stop()
```

## Internal Implementation Model

An actor can be implemented on top of a virtual thread with a predefined message consumption loop.

Conceptually:

```python
async def actor_loop(
    ctx: Context,
    inbox: Inbox[Message],
) -> None:
    async for message in inbox:
        await registered_handler(ctx, message)
```

The inbox is never exposed to the actor's registered handler.

The runtime must ensure that the next message is not handled until the current handler invocation has finished.

## Actor vs. VirtualThread

| Characteristic | VirtualThread | Actor |
|---|---|---|
| Typed context | Yes | Yes |
| Internal inbox | Yes | Yes |
| Public `.send()` | Yes | Yes |
| Startup hook | Yes | Yes |
| Shutdown hook | Yes | Yes |
| Handler receives | Context and entire inbox | Context and current message |
| Handler invocation | Once per startup | Once per received message |
| Execution loop | Developer-controlled | Runtime-controlled |
| Message consumption | Developer-controlled | Runtime-controlled |
| Native batching | Through inbox | Not exposed |
| Independent periodic work | Supported by handler | Requires external triggers |
| Sequential message handling | Developer-defined | Runtime-enforced |

## Use Cases

- State machines.
- Chat room coordinators.
- Shopping carts.
- Order management.
- Workflow coordination.
- Message routing.
- Game entities.
- Document coordination.
- Agent decision-making.
- Stateful application services.

---

# 4. Sender

## Pitch

A `Sender` is a minimal typed interface representing a destination that accepts messages.

It allows components to communicate without depending on the concrete implementation of the destination.

Both actors and virtual threads implement this interface.

## API

```python
from typing import Protocol, TypeVar


M = TypeVar("M", contravariant=True)


class Sender(Protocol[M]):
    async def send(self, message: M) -> None:
        ...
```

## Example

```python
@dataclass
class CoordinatorContext:
    embeddings: Sender[EmbeddingRequest]
    analysis: Sender[AnalysisRequest]
    notifications: Sender[Notification]
```

```python
@coordinator.handler
async def handler(
    ctx: CoordinatorContext,
    message: ChapterUpdated,
) -> None:
    await ctx.embeddings.send(
        EmbeddingRequest(message.chapter_id)
    )

    await ctx.analysis.send(
        AnalysisRequest(message.chapter_id)
    )
```

The coordinator does not need to know whether a destination is an actor, virtual thread, or another compatible messaging implementation.

## Capability Separation

| Interface | Responsibility |
|---|---|
| `Sender` | Send messages |
| `Inbox` | Receive messages |
| `VirtualThread` | Manage execution and send messages |
| `Actor` | Manage execution and send messages |
| `VirtualProcess` | Manage and compose execution contexts |

## Sending Contracts

- `.send()` accepts a typed message.
- The message is placed into the destination's internal inbox.
- Successful sending indicates acceptance, not successful processing.
- Sending to a stopped execution context raises a library-specific exception.
- Bounded inboxes apply backpressure.
- Processing acknowledgments are a separate concern.
- Message durability is a separate concern.

---

# 5. VirtualProcess

## Pitch

A `VirtualProcess` is a managed collection of execution contexts with a shared typed context and a collective lifetime.

It acts as a resource ownership boundary, composition mechanism, and lifecycle supervisor.

A virtual process can contain virtual threads, actors, and potentially nested virtual processes.

Its context acts as a shared resource space accessible to its children.

Conceptually:

- A virtual thread has its own backpack.
- An actor has its own backpack.
- A virtual process provides a shared backpack for its children.

The process context may contain database pools, HTTP clients, repositories, configuration, caches, and references to other application services.

Each child constructs its own local context, potentially using resources provided by the parent process.

## API

```python
from aiotasks import VirtualProcess


@dataclass
class ProcessContext:
    pool: DatabasePool
    config: Configuration


process = VirtualProcess[ProcessContext]()
```

### Startup

```python
@process.startup
async def startup() -> ProcessContext:
    return ProcessContext(
        pool=await create_database_pool(),
        config=load_configuration(),
    )
```

### Shutdown

```python
@process.shutdown
async def shutdown(ctx: ProcessContext) -> None:
    await ctx.pool.close()
```

### Register execution contexts

```python
process.register("scheduler", scheduler)
process.register("writer", writer)
process.register("coordinator", coordinator)
```

### Lifecycle

```python
await process.start()

await scheduler.send(RunImmediately())

await process.stop()
```

Starting the process initializes its context and starts its registered children.

Stopping the process stops its children before disposing of shared resources.

## Parent Context Injection

A child may construct its local context using the parent's context.

```python
@dataclass
class WriterContext:
    repository: AuditRepository
```

```python
@writer.startup
async def startup(
    parent: ProcessContext,
) -> WriterContext:
    return WriterContext(
        repository=AuditRepository(parent.pool)
    )
```

The parent owns the database pool.

The child owns its repository and local execution state.

The exact generic typing mechanism for parent context injection remains to be finalized.

## Parent-Child Communication

A parent process can communicate with its children through their public messaging interfaces.

```python
await scheduler.send(Pause())
await writer.send(Flush())
await cache_thread.send(Refresh())
```

The process does not need to manipulate child contexts or underlying tasks.

Children can also communicate with their siblings through injected `Sender` references.

This enables hierarchical composition without requiring hierarchical communication.

A parent owns its children's lifetimes, but messages can flow between any components with appropriate sender references.

## Lifecycle Control vs. Behavioral Control

| Lifecycle control | Behavioral control |
|---|---|
| `.start()` | `.send(Resume())` |
| `.stop()` | `.send(Pause())` |
| Runtime-defined | Application-defined |
| Controls existence | Controls behavior |

The runtime does not need to understand domain-specific messages such as `Pause`, `Refresh`, or `Flush`.

The receiving execution context interprets them.

## Example: Data Pipeline

```text
DataPipelineProcess
│
├── Shared ProcessContext
│   ├── Database pool
│   ├── Configuration
│   └── Repositories
│
├── KafkaConsumerThread
├── TransformationThread
├── DatabaseWriterThread
├── HealthMonitorThread
└── CoordinatorActor
```

The coordinator can respond to changing conditions by sending messages to the appropriate children.

```python
await consumer.send(ReduceConsumptionRate())
await writer.send(ChangeBatchSize(size=1000))
```

The children adapt without restarting.

## Lifecycle Invariants

- The process context is initialized before its children.
- Each child has its own execution context.
- Shared resources remain available while children are running.
- Children stop before parent-owned resources are disposed of.
- Child failures are observable.
- The process owns the lifecycle of its registered children.
- A process must not leave unmanaged child execution contexts behind after successful shutdown.

## Use Cases

- Application runtimes.
- Chat rooms.
- Persistent AI agents.
- User-specific services.
- Data pipelines.
- Desktop application daemons.
- WebSocket connection runtimes.
- Application infrastructure.
- Hierarchical service composition.

---

# 6. AsyncOperation

## Pitch

An `AsyncOperation` represents a finite asynchronous computation with a typed input, typed output, typed execution context, and lifecycle hooks.

It encapsulates the preparation, execution, success handling, error handling, and cleanup of an operation.

Unlike virtual threads and actors, its context belongs to an individual invocation rather than a long-lived execution environment.

An operation can be invoked independently or composed inside a virtual thread, actor, virtual process, HTTP handler, or scheduled job.

## API

```python
from aiotasks import AsyncOperation


@dataclass
class SummaryInput:
    document_id: str


@dataclass
class SummaryContext:
    document: Document
    started_at: float


@dataclass
class SummaryResult:
    summary: str
```

```python
summarize = AsyncOperation[
    SummaryContext,
    SummaryInput,
    SummaryResult,
]()
```

### Before

Construct the invocation-specific context.

```python
@summarize.before
async def before(
    payload: SummaryInput,
) -> SummaryContext:
    return SummaryContext(
        document=await load_document(payload.document_id),
        started_at=monotonic(),
    )
```

### Handler

Execute the operation.

```python
@summarize.handler
async def handler(
    ctx: SummaryContext,
    payload: SummaryInput,
) -> SummaryResult:
    summary = await generate_summary(ctx.document)

    return SummaryResult(summary=summary)
```

### Success

```python
@summarize.success
async def success(
    ctx: SummaryContext,
    result: SummaryResult,
) -> None:
    await save_summary(ctx.document.id, result.summary)
```

### Error

```python
@summarize.error
async def error(
    ctx: SummaryContext,
    exc: BaseException,
) -> None:
    logger.error("Summarization failed: %s", exc)
```

### Settled

Execute cleanup regardless of the handler's outcome, provided the invocation context was successfully constructed.

```python
@summarize.settled
async def settled(ctx: SummaryContext) -> None:
    logger.info(
        "Operation took %.2fs",
        monotonic() - ctx.started_at,
    )
```

### Invocation

```python
result = await summarize.run(
    SummaryInput(document_id="123")
)
```

## Lifecycle

```text
Input
  │
  ▼
Before
  │
  ▼
Invocation Context
  │
  ▼
Handler
  │
  ├── Success ──► Success Hook
  │
  └── Failure ──► Error Hook
                     │
                     ▼
                 Settled Hook
                     │
                     ▼
             Result or Exception
```

Each invocation constructs its own context.

Concurrent invocations must not share invocation-specific state.

## Composition With Virtual Threads

```python
@writer.handler
async def handler(
    ctx: WriterContext,
    inbox: Inbox[AuditEvent],
) -> None:
    async for batch in inbox.batches(
        max_size=500,
        timeout=5,
    ):
        await persist_audit_events.run(
            AuditBatch(
                repository=ctx.repository,
                events=batch,
            )
        )
```

The virtual thread owns the continuous execution loop.

The async operation owns the lifecycle of each individual database write.

## Composition With Actors

```python
@order_actor.handler
async def handler(
    ctx: OrderContext,
    message: OrderMessage,
) -> None:
    match message:
        case CreateOrder():
            await create_order.run(message)

        case CancelOrder():
            await cancel_order.run(message)

        case RefundOrder():
            await refund_order.run(message)
```

The actor coordinates stateful message processing.

The operations encapsulate individual business actions.

## Use Cases

- Database transactions.
- API calls.
- LLM invocations.
- Data transformations.
- Validation.
- Audit logging.
- Resource acquisition and cleanup.
- Instrumented business operations.
- Agent actions.
- HTTP route execution.

---

# 7. SignalBus

## Pitch

A `SignalBus` provides typed, asynchronous, application-wide event distribution.

It allows components to announce that something has happened without knowing which components are interested in the event.

Unlike a virtual thread's `.send()` method, which targets a specific destination, signal dispatch is designed for fan-out to interested subscribers.

A signal bus can be implemented internally using virtual threads, inboxes, and subscriber registries.

## API

```python
from aiotasks import SignalBus


@dataclass(frozen=True)
class UserRegistered:
    user_id: str


@dataclass(frozen=True)
class ChapterUpdated:
    chapter_id: str


type Signal = UserRegistered | ChapterUpdated
```

```python
signals = SignalBus[ApplicationContext, Signal]()
```

### Startup

```python
@signals.startup
async def startup() -> ApplicationContext:
    return await initialize_context()
```

### Subscribers

```python
@signals.subscribe(UserRegistered)
async def send_welcome_email(
    ctx: ApplicationContext,
    signal: UserRegistered,
) -> None:
    await ctx.email_service.send_welcome(signal.user_id)
```

```python
@signals.subscribe(ChapterUpdated)
async def update_embeddings(
    ctx: ApplicationContext,
    signal: ChapterUpdated,
) -> None:
    await ctx.embedding_thread.send(
        EmbeddingRequest(signal.chapter_id)
    )
```

```python
@signals.subscribe(ChapterUpdated)
async def analyze_continuity(
    ctx: ApplicationContext,
    signal: ChapterUpdated,
) -> None:
    await ctx.continuity_thread.send(
        AnalysisRequest(signal.chapter_id)
    )
```

### Lifecycle and dispatch

```python
await signals.start()

await signals.dispatch(
    ChapterUpdated(chapter_id="123")
)

await signals.stop()
```

## Integration With HTTP Applications

```python
@app.patch("/chapters/{chapter_id}")
async def update_chapter(
    chapter_id: str,
    payload: ChapterUpdate,
):
    chapter = await chapter_service.update(
        chapter_id,
        payload,
    )

    await signals.dispatch(
        ChapterUpdated(chapter_id=chapter_id)
    )

    return chapter
```

The HTTP handler announces a domain event without knowing which application services will respond.

## Direct Messaging vs. Signals

| Direct messaging | Signals |
|---|---|
| `.send(message)` | `.dispatch(signal)` |
| Specific destination | Interested subscribers |
| Explicit recipient | Decoupled recipients |
| Commands and messages | Domain events and announcements |
| One destination inbox | Potentially multiple subscribers |

## Delivery Considerations

An in-memory signal bus is local to its application process.

It does not guarantee delivery across application restarts or multiple OS processes.

Critical domain events should use durable infrastructure such as a transactional outbox, persistent event log, or external message broker.

---

# 8. Composing the Primitives

The primitives are designed to complement one another.

A virtual process provides shared resources and lifecycle management.

Actors coordinate behavior and route messages.

Virtual threads perform continuous or independently managed work.

Async operations encapsulate finite computations.

Inboxes provide message consumption.

Senders provide direct communication.

Signals provide decoupled event distribution.

## Example: Intelligent Document Processing

```text
DocumentProcessingProcess
│
├── Shared ProcessContext
│
├── DocumentCoordinatorActor
│
├── EmbeddingThread
│   └── EmbedBatchOperation
│
├── ContinuityThread
│   └── AnalyzeContinuityOperation
│
├── KnowledgeGraphThread
│   └── UpdateKnowledgeGraphOperation
│
└── NotificationThread
    └── SendNotificationOperation
```

The coordinator routes incoming messages to the appropriate virtual threads.

```python
@coordinator.handler
async def handler(
    ctx: CoordinatorContext,
    message: DocumentMessage,
) -> None:
    match message:
        case DocumentUpdated(document_id):
            await ctx.embeddings.send(
                EmbeddingRequest(document_id)
            )

            await ctx.continuity.send(
                AnalysisRequest(document_id)
            )

        case AnalysisCompleted(findings):
            await ctx.notifications.send(
                FindingsAvailable(findings)
            )
```

Each virtual thread independently determines how to consume its messages.

One may batch requests, another may debounce them, and another may process them immediately.

Results can be sent back to the coordinator, enabling feedback loops and reactive workflows.

---

# 9. Persistent Agent Runtimes

The primitives provide a foundation for continuously operating AI agents.

A persistent agent can be represented as a virtual process containing specialized actors and virtual threads.

```text
AgentProcess
│
├── AgentContext
├── CoordinatorActor
├── ObservationThread
├── ReasoningThread
├── ExecutionThread
├── MemoryThread
├── ReflectionThread
└── SchedulerThread
```

Unlike a conventional invocation-scoped agent, a persistent agent remains alive between reasoning cycles.

It receives stimuli through typed messages and performs work when appropriate.

```python
@reasoning_thread.handler
async def handler(
    ctx: ReasoningContext,
    inbox: Inbox[Stimulus],
) -> None:
    async for stimulus in inbox:
        await reasoning_cycle.run(
            ReasoningInput(
                context=ctx,
                stimulus=stimulus,
            )
        )
```

When there is nothing to do, the execution context waits for another message.

The agent remains alive without continuously invoking an LLM.

Individual reasoning cycles should have bounded execution budgets, deadlines, and permissions.

The agent's lifetime is independent of the lifetime of any individual task.

Durable objectives, memory, and pending work must be persisted separately if the agent is expected to survive application restarts.

---

# 10. Framework Infrastructure

The primitives can also be used as internal infrastructure for higher-level application frameworks.

Framework developers can use virtual threads, actors, virtual processes, and async operations without exposing those abstractions to application developers.

## Example: HTTP Framework

An HTTP server could internally represent every incoming request as a finite virtual thread.

The virtual thread owns a request-specific context and terminates when request processing and response delivery complete, fail, or are cancelled.

Application developers would continue writing ordinary HTTP handlers.

```python
@app.get("/users/{user_id}")
async def get_user(user_id: str) -> User:
    return await user_service.get_user(user_id)
```

The framework manages the underlying execution context transparently.

| Framework capability | Internal primitive |
|---|---|
| Application lifespan | VirtualProcess |
| HTTP request | VirtualThread |
| Route execution | AsyncOperation |
| Request-scoped resources | Thread context |
| SSE connection | VirtualThread |
| WebSocket connection | VirtualProcess |
| Background service | VirtualThread |
| Internal coordination | Actor |
| Application events | SignalBus |

This approach allows higher-level frameworks to share a common execution model while maintaining independent public APIs.

---

# 11. Execution Context Hierarchy

The primitives establish several distinct resource and execution lifetimes.

| Context | Lifetime |
|---|---|
| VirtualProcess context | Process lifetime |
| VirtualThread context | Thread lifetime |
| Actor context | Actor lifetime |
| AsyncOperation context | Individual invocation |

A typical hierarchy might look like:

```text
Application VirtualProcess
│
├── Shared application resources
│
└── VirtualThread
    │
    ├── Thread-local resources
    │
    ├── AsyncOperation invocation
    │   └── Invocation-local resources
    │
    └── AsyncOperation invocation
        └── Invocation-local resources
```

Resources should belong to the narrowest execution scope that requires ownership of them.

Parent-owned resources must remain available until their dependent children have finished shutting down.

Shared mutable context is not automatically synchronized or isolated. Components must establish clear ownership and concurrency contracts for shared state.

---

# 12. Relationship to Existing Infrastructure

The execution primitives complement the existing infrastructure provided by `aiotasks`.

| Primitive | Responsibility |
|---|---|
| TaskQueue | Buffer discrete units of work |
| TaskRunner | Execute registered and scheduled tasks |
| EventLog | Persist events and failures |
| Inbox | Consume typed messages |
| Sender | Send typed messages |
| VirtualThread | Manage independent execution flows |
| Actor | Process messages sequentially |
| VirtualProcess | Compose and manage execution contexts |
| AsyncOperation | Manage finite computation lifecycles |
| SignalBus | Distribute application events |

The execution primitives do not replace durable queues or persistent event logs.

Instead, they provide the execution environments within which those infrastructure components can operate.

---

# 13. Proposed Package Organization

```text
aiotasks/
│
├── messaging/
│   ├── inbox.py
│   ├── sender.py
│   └── signal_bus.py
│
├── execution/
│   ├── virtual_thread.py
│   ├── actor.py
│   ├── virtual_process.py
│   └── async_operation.py
│
├── task_queue/
├── task_runner/
├── event_log/
│
└── exceptions.py
```

The underlying asyncio machinery remains encapsulated within the implementation.

Public interfaces should expose library-specific abstractions and exceptions rather than raw asyncio queues, tasks, or futures.

---

# 14. Core Design Invariants

## Encapsulation

Execution contexts own their internal state and message consumption behavior.

External components communicate through explicit public interfaces.

## Typed Communication

Messages, contexts, operation inputs, and operation outputs are statically typed.

## Lifecycle Ownership

Every managed execution context has an explicit owner and lifetime.

## Resource Ownership

Resources are initialized and disposed of by their owning execution scope.

## Composition

Primitives can be combined without requiring framework-specific integrations.

## Separation of Responsibilities

Actors coordinate and react.

Virtual threads control execution loops.

Virtual processes compose and manage execution environments.

Async operations encapsulate finite computations.

Inboxes consume messages.

Senders deliver messages.

Signal buses distribute events.

## Implementation Encapsulation

Application developers should not need to manipulate asyncio primitives directly when using the library.

## Minimalism

The library should expose a small number of general-purpose primitives rather than specialized abstractions for every possible use case.

---

# 15. Contracts Requiring Finalization

Before implementation, the following behaviors must be explicitly defined and tested:

| Area | Required contract |
|---|---|
| Startup | Readiness guarantees and concurrent startup calls |
| Startup failure | Cleanup of partially initialized resources |
| Shutdown | Graceful draining versus immediate cancellation |
| Messaging | Sending before startup, during shutdown, and after termination |
| Backpressure | Bounded inbox capacity and blocked sender behavior |
| Inbox closure | Buffered messages and waiting receivers |
| Cancellation | Propagation and cleanup guarantees |
| Actor failures | Continue, terminate, or supervise |
| Thread failures | Failure reporting and lifecycle transitions |
| Process failures | Child failure propagation and supervision |
| Process startup | Partial startup rollback |
| Parent context | Generic typing and dependency injection |
| Operation hooks | Exceptions raised by lifecycle hooks |
| Operation cancellation | Error and settled hook behavior |
| Signal distribution | Subscriber ordering, isolation, and failure handling |
| Restart | Context recreation and pending message behavior |
| Acknowledgments | Distinction between message acceptance and processing |
| Durability | Integration with persistent infrastructure |
| Concurrency | Deadlock prevention and shared-state ownership |

These contracts should be documented before implementation and verified through adversarial tests.

---

# Summary

The entire execution model can be expressed through a small vocabulary:

```python
await component.start()
await component.send(message)
await component.stop()
```

And finite computations:

```python
result = await operation.run(payload)
```

The fundamental distinctions are:

| Abstraction | Mental model |
|---|---|
| Inbox | A mailbox |
| Sender | A destination for messages |
| VirtualThread | A coroutine with a backpack and mailbox |
| Actor | A worker processing one message at a time |
| VirtualProcess | A team with shared resources and a shared lifetime |
| AsyncOperation | A computation with preparation and cleanup |
| SignalBus | An application-wide announcement system |

`aiotasks` aims to provide a general-purpose asynchronous application runtime upon which applications and higher-level frameworks can be built.

The complexity belongs inside the runtime, not inside the application developer's head.
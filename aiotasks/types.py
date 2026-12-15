from collections.abc import Callable, Awaitable


type StartupHook[T] = Callable[[], Awaitable[T]]
type ShutdownHook[T] = Callable[[T], Awaitable[None]]
type EventHandler = Callable[..., Awaitable[None]]
type Task[T] = Callable[[T], Awaitable[None]]
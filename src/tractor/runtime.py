"""The `Runtime` — the top-level orchestration object for a tractor application."""

from __future__ import annotations

from asyncio import CancelledError, Event, Future
from collections.abc import Sized
from contextlib import AbstractAsyncContextManager, suppress
from types import TracebackType
from typing import TYPE_CHECKING, Self, override

from tractor.control_flow import ControlFlow, CrashPolicy, LogCrashPolicy
from tractor.inbox import Inbox
from tractor.protocols import RuntimeLike

if TYPE_CHECKING:
    from tractor.actor import Actor
    from tractor.cell import ActorCell
    from tractor.message import Message
    from tractor.ref import ActorRef


class RuntimeClosedError(Exception):
    """Raised when ``Runtime.spawn`` is invoked during Runtime shutdown."""

    def __init__(self):
        super().__init__("Attempted to spawn actor during runtime shutdown")


class Runtime(RuntimeLike, AbstractAsyncContextManager["Runtime", None], Sized):
    """
    The top-level orchestration object.

    Create one at application startup and use it to spawn all actors:

    ```python
    runtime = Runtime()
    ref = runtime.spawn(MyActor())
    await runtime.ask(ref, MyMessage())
    ```

    Inside message handlers, use `ctx.ask` / `ctx.tell` which forward here,
    carrying sender identity for future tracing.

    :param crash_policy: observer called after every actor panic (after the
        actor's own `on_panic` has already made its `ControlFlow` decision).
        Defaults to `LogCrashPolicy`.
    """

    def __init__(self, crash_policy: CrashPolicy | None = None) -> None:
        self._crash_policy: CrashPolicy = crash_policy or LogCrashPolicy()
        self._actors: dict[ActorRef[Actor], ActorCell] = {}
        self._shutting_down: Event = Event()

    @override
    def spawn[A: Actor](
        self,
        actor: A,
        *,
        capacity: int | None = None,
    ) -> ActorRef[A]:
        """
        Spawn `actor` and return a handle to it.

        :param actor: the actor instance to wrap and start
        :param capacity: inbox capacity (`None` for unbounded)
        :return: an `ActorRef` through which messages can be addressed
        :raises `RuntimeShutdownError: if called during runtime shutdown
        """
        # Deferred: `runtime` is imported (via `decorators`) before `ref`/`cell`
        # in the package init order, so importing them at module top would force
        # those modules to load mid-`runtime`-import. Constructing here sidesteps
        # the ordering entirely.
        from tractor.cell import ActorCell
        from tractor.ref import ActorRef

        if self._shutting_down.is_set():
            raise RuntimeClosedError()

        inbox = Inbox(capacity=capacity, owner=type(actor))
        ref = ActorRef(actor, self)
        self._actors[ref] = ActorCell(actor, ref, inbox, self)
        return ref

    def _inbox_for(self, actor: ActorRef[Actor]) -> Inbox:
        return self._actors[actor].inbox

    @override
    async def ask[A: Actor, R](
        self,
        ref: ActorRef[A],
        message: Message[A, R],
    ) -> R:
        """Send `message` to `ref` and wait for the reply."""
        future = await self._inbox_for(ref).ask(message)
        return await future

    @override
    async def tell[A: Actor, R](
        self,
        ref: ActorRef[A],
        message: Message[A, R],
    ) -> None:
        """Send `message` to `ref` without waiting for a reply."""
        await self._inbox_for(ref).tell(message)

    @override
    async def forward[A: Actor, R](
        self,
        ref: ActorRef[A],
        message: Message[A, R],
    ) -> Future[R]:
        """
        Send `message` to `ref` and return its reply future *without* awaiting it.

        Like `ask`, but the caller is handed the pending reply future
        instead of blocking on it. This is the entry point for reply
        *forwarding* (see `Context.forward`): a handler delegates its own
        reply to `ref` by linking this future into the original caller's,
        leaving the delegating actor free to process its next message.

        :param ref: the target actor
        :param message: the message to send
        :return: a future for the reply
        """
        return await self._inbox_for(ref).ask(message)

    def try_tell[A: Actor, R](
        self,
        ref: ActorRef[A],
        message: Message[A, R],
    ) -> None:
        """
        Non-blocking tell. Raises `asyncio.QueueFull` if the inbox has no capacity.

        :param ref: the target actor
        :param message: the message to send
        """
        self._inbox_for(ref).try_tell(message)

    def try_ask[A: Actor, R](
        self,
        ref: ActorRef[A],
        message: Message[A, R],
    ) -> Future[R]:
        """
        Non-blocking ask. Raises `asyncio.QueueFull` if the inbox has no capacity.

        Returns a future that resolves to the reply once the actor processes it.

        :param ref: the target actor
        :param message: the message to send
        :return: a future for the reply
        """
        return self._inbox_for(ref).try_ask(message)

    @override
    def notify_crash(
        self,
        actor: object,
        exc: BaseException,
        flow: ControlFlow,
    ) -> None:
        """Called by the driver unconditionally after every panic."""
        self._crash_policy.on_crash(actor, exc, flow)

    @override
    async def stop_actor(self, ref: ActorRef[Actor]) -> None:
        """Gracefully stop a single actor. Backs `ActorRef.stop`."""
        await self._actors[ref].stop()

    @override
    async def join_actor(self, ref: ActorRef[Actor]) -> None:
        """Wait for a single actor to terminate on its own. Backs `ActorRef.join`."""
        await self._actors[ref].join()

    @override
    async def __aenter__(self) -> Self:
        return self

    @override
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
        /,
    ) -> None:
        await self.stop()

    async def stop(self):
        """Stop the runtime by stopping all actors"""
        self._shutting_down.set()
        for cell in reversed(self._actors.values()):
            with suppress(CancelledError):
                await cell.stop()

    def count(self) -> int:
        return len(self._actors)

    @override
    def __len__(self) -> int:
        return self.count()


__all__ = ["Runtime"]

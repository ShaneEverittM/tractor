"""The `ActorCell` — the runtime's private execution state for one actor.

An `ActorRef` is the opaque *address* of an actor; the `ActorCell` is the
machinery behind that address: the actor instance, its `Inbox`, the driver
task, and the lifecycle that stops it. The `Runtime` owns one cell per actor,
keyed by the actor's `ActorRef` (`Runtime._actors`).

The cell holds the *producer* side of the inbox — the only object that can
enqueue sends — which is what keeps every send observable at the runtime (see
the Runtime invariant in `runtime.py`). Splitting the cell out of `ActorRef`
is what lets the ref stay a pure address that cannot itself send; the driver
gets only the receive and lifecycle faces of the inbox.
"""

from __future__ import annotations

import asyncio
from asyncio import CancelledError
from contextlib import suppress
from typing import final

from tractor.actor import Actor
from tractor.control_flow import ControlFlow
from tractor.handles import InboxHandle, ResponderHandle
from tractor.inbox import Inbox
from tractor.message import Context
from tractor.protocols import RuntimeLike
from tractor.ref import ActorRef


@final
class ActorCell:
    """
    The runtime-owned execution state for a single actor.

    Constructed by `Runtime.spawn` *after* the actor's `ActorRef` exists, so
    the driver can seal a `Context` around that ref for every message it
    dispatches. The cell starts the driver task on construction.

    Not parameterized by the actor type: `spawn` has the precise `A` and does
    the (sound, covariant) upcast to `Actor` / `ActorRef[Actor]` on the way
    in, and every dispatch re-erases `R` in `Responder.respond` — so nothing
    inside the driver needs `A`.
    """

    def __init__(
        self,
        actor: Actor,
        ref: ActorRef[Actor],
        inbox: Inbox,
        runtime: RuntimeLike,
    ):
        self._actor = actor
        self._inbox = inbox
        self._runtime = runtime

        # The receive face handed to `Actor.step`. Sealing the actor and its
        # `Context` here — rather than on the ref — is what lets `step` stay
        # type-erased (see handles.py). The `Context(ref)` capture is why the
        # ref must be constructed before the cell.
        async def recv() -> ResponderHandle:
            responder = await inbox.get_for(type(actor))
            return ResponderHandle(lambda: responder.respond(actor, Context(ref)))

        self._inbox_handle = InboxHandle(recv)
        self._task = asyncio.create_task(self._driver())

    @property
    def inbox(self) -> Inbox:
        """The producer side of the inbox, used by the runtime to deliver sends."""
        return self._inbox

    async def _driver(self) -> None:
        try:
            try:
                await self._actor.on_start()
            except CancelledError:
                raise
            except BaseException as exc:
                # A startup panic is always terminal: on_panic and the crash
                # policy still observe it, but a Continue cannot override the
                # stop — there is no running state to continue into.
                flow = await self._actor.on_panic(exc)
                self._runtime.notify_crash(self._actor, exc, flow)
                return  # on_stop still called from outer finally

            while True:
                try:
                    handle = await self._actor.step(self._inbox_handle)
                except CancelledError:
                    raise
                except BaseException as exc:
                    flow = await self._actor.on_panic(exc)
                    self._runtime.notify_crash(self._actor, exc, flow)
                    if flow is ControlFlow.Stop:
                        break
                    continue

                if handle is not None:
                    try:
                        await handle.respond()
                    except CancelledError:
                        raise
                    except BaseException as exc:
                        # Reply future already resolved in Responder.respond()
                        flow = await self._actor.on_panic(exc)
                        self._runtime.notify_crash(self._actor, exc, flow)
                        if flow is ControlFlow.Stop:
                            break
        finally:
            self._inbox.drain()
            try:
                await self._actor.on_stop()
            except CancelledError:
                raise
            except BaseException as exc:
                self._runtime.notify_crash(self._actor, exc, ControlFlow.Stop)

    async def stop(self) -> None:
        """Gracefully stop this actor."""
        # Yield once so the driver task has had at least one event loop turn.
        # In Python 3.14+, cancelling a task before its first turn skips the
        # coroutine body entirely — on_start and on_stop would never run.
        await asyncio.sleep(0)
        _ = self._task.cancel()
        with suppress(CancelledError):
            await self._task
        self._inbox.shutdown()
        self._inbox.drain()  # resolve any messages enqueued in the race window

    async def join(self) -> None:
        """Wait for this actor to terminate on its own."""
        with suppress(CancelledError):
            await self._task
        self._inbox.shutdown()
        self._inbox.drain()  # resolve any messages enqueued in the race window


__all__ = ["ActorCell"]

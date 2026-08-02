"""The definition of the `ActorRef` class, for interacting with `Actor`s."""

from __future__ import annotations

from typing import TYPE_CHECKING, final

from tractor.actor import Actor

if TYPE_CHECKING:
    from tractor.protocols import RuntimeLike


@final
class ActorRef[A: Actor]:
    """
    An opaque address for an actor of type `A`.

    Use `Runtime.ask` / `Runtime.tell` to send messages from outside an actor.
    Use `ctx.ask` / `ctx.tell` from inside a `Message.dispatch` handler.
    `ActorRef` intentionally has no `ask`/`tell` methods so that every send is
    observable at the runtime level — the sendable side of the inbox lives in
    the runtime's `ActorCell`, never here. `stop` / `join` delegate to the
    runtime, which owns the cell (the inbox and driver task).
    """

    def __init__(self, actor: A, runtime: RuntimeLike):
        """
        Address an actor.

        Prefer `Runtime.spawn()` over constructing this directly — it builds
        the actor's `ActorCell` and registers it so sends are observable.

        :param actor: the actor this ref addresses
        :param runtime: the owning runtime
        """
        # `_actor` is the ref's identity, but it is also load-bearing for
        # typing: this private, bare-`A` attribute is what makes `ActorRef`
        # covariant in `A` (see tests/test_type_safety.py::test_variance_contract).
        # Do not drop it or retype it into an invariant position (e.g. a
        # `list[A]`) — that would silently flip the shipped variance contract.
        self._actor: A = actor
        self._runtime: RuntimeLike = runtime

    @property
    def runtime(self) -> RuntimeLike:
        return self._runtime

    async def stop(self) -> None:
        """Gracefully stop the addressed actor."""
        await self._runtime.stop_actor(self)

    async def join(self) -> None:
        """Wait for the addressed actor to terminate on its own."""
        await self._runtime.join_actor(self)


__all__ = ["ActorRef"]

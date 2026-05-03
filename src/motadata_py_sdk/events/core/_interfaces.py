"""Public Protocol surface of ``events.core`` (TPRD §5.2).

These are ``typing.Protocol``-shaped contracts — duck-typed at runtime;
verified at compile time by ``mypy --strict``. We deliberately do NOT mark
any of them ``@runtime_checkable``: ``isinstance(impl, Publisher)`` would
return True based purely on method-name presence, which is misleading for
async messaging contracts where parameter types matter. Use mypy instead.

* ``NatsMsg`` — structural shape of a NATS message (mirrors ``nats.aio.msg.Msg``).
* ``Context`` — opaque async context marker; concrete = ``dict[str, Any]``
  or ``contextvars.copy_context()`` snapshot.
* ``Publisher`` — async publisher with ``publish``/``request``/``close``.
* ``Subscriber`` — async subscriber with ``subscribe``/``queue_subscribe``/
  ``close``.
* ``Subscription`` — handle to an active subscription; ``unsubscribe`` is
  immediate teardown, ``drain`` is graceful (stop new deliveries, finish
  in-flight).
* ``MessageHandler`` — ``Callable[[Context, NatsMsg], Awaitable[None]]``;
  raise an exception to signal failure (Go returns ``error``).

[traces-to: TPRD-§5.2]
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Protocol


class NatsMsg(Protocol):
    """Structural contract for a NATS message.

    Concrete impls come from nats-py (``nats.aio.msg.Msg``); we type-only
    against this Protocol to avoid leaking nats-py into the runtime API.

    [traces-to: TPRD-§5.2-NatsMsg]
    """

    subject: str
    data: bytes
    headers: dict[str, str] | None
    reply: str


class Context(Protocol):
    """Opaque async context marker.

    In Python this is just the implicit asyncio context; we model it as a
    Protocol to keep ``ExtractHeaders``/``InjectContext`` signatures
    explicit. Concrete type = ``dict[str, Any]`` or
    ``contextvars.copy_context()`` snapshot.

    [traces-to: TPRD-§5.2-Context]
    """


# MessageHandler is a Callable type alias, NOT a Protocol — it represents
# any awaitable callable with the documented (Context, NatsMsg) -> None shape.
# Raise an exception to signal failure (Go returns ``error``).
MessageHandler = Callable[[Context, NatsMsg], Awaitable[None]]
"""[traces-to: TPRD-§5.2-MessageHandler]"""


class Publisher(Protocol):
    """Async publisher with ``publish``/``request``/``close``.

    [traces-to: TPRD-§5.2-Publisher-Protocol]
    """

    async def publish(self, subject: str, msg: NatsMsg) -> None:
        """Send ``msg`` to ``subject`` fire-and-forget."""
        ...

    async def request(self, subject: str, msg: NatsMsg) -> NatsMsg:
        """Send ``msg`` to ``subject`` and await a reply."""
        ...

    async def close(self) -> None:
        """Close the publisher; subsequent operations raise."""
        ...


class Subscriber(Protocol):
    """Async subscriber with ``subscribe``/``queue_subscribe``/``close``.

    [traces-to: TPRD-§5.2-Subscriber-Protocol]
    """

    async def subscribe(
        self, subject: str, handler: MessageHandler,
    ) -> Subscription:
        """Subscribe ``handler`` to ``subject`` (may include wildcards)."""
        ...

    async def queue_subscribe(
        self, subject: str, queue: str, handler: MessageHandler,
    ) -> Subscription:
        """Subscribe ``handler`` to ``subject`` within queue group ``queue``."""
        ...

    async def close(self) -> None:
        """Close the subscriber and drain all subscriptions."""
        ...


class Subscription(Protocol):
    """Handle to an active subscription.

    [traces-to: TPRD-§5.2-Subscription-Protocol]
    """

    def subject(self) -> str:
        """Return the subscribed subject (may include wildcards)."""
        ...

    async def unsubscribe(self) -> None:
        """Immediate teardown; drops in-flight + queued messages."""
        ...

    async def drain(self) -> None:
        """Graceful: stop new deliveries, finish in-flight."""
        ...

    def is_valid(self) -> bool:
        """``True`` until the subscription is unsubscribed or drained."""
        ...


__all__ = [
    "Context",
    "MessageHandler",
    "NatsMsg",
    "Publisher",
    "Subscriber",
    "Subscription",
]

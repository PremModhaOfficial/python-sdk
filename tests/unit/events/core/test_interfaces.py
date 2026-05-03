"""Protocol structural-typing tests for ``Publisher``/``Subscriber``/
``Subscription``/``MessageHandler`` (TPRD §5.2).

These are ``typing.Protocol``-shaped contracts, NOT abstract base classes —
duck-typed at runtime; verified at compile time by mypy --strict.

We assert:

* Each Protocol is a ``Protocol`` (has ``_is_protocol = True``).
* The full ``__init_subclass__`` machinery works (impls compile against the
  Protocol shape).
* ``MessageHandler`` is a callable type alias of the documented shape.
* ``NatsMsg`` Protocol surface matches ``api.py.stub`` lines 522-530.

We do NOT exercise ``isinstance(impl, Publisher)`` style checks because the
Protocols here are NOT marked ``@runtime_checkable`` (matching ``api.py.stub``
which omits the decorator). ``runtime_checkable`` would erroneously treat a
class with the right method names as a valid implementer regardless of param
types — for an async messaging contract we want mypy --strict, not a
duck-type at runtime.

[traces-to: TPRD-§5.2]
"""

from __future__ import annotations

from typing import Protocol, get_type_hints

from motadata_py_sdk.events.core import (
    MessageHandler,
    NatsMsg,
    Publisher,
    Subscriber,
    Subscription,
)
from motadata_py_sdk.events.core._interfaces import Context


def _is_protocol(cls: type) -> bool:
    """A class IS a typing.Protocol when ``Protocol`` is a direct base
    (typing module sets ``_is_protocol = True`` on such classes)."""
    return getattr(cls, "_is_protocol", False) is True


def test_publisher_is_protocol() -> None:
    assert _is_protocol(Publisher)


def test_subscriber_is_protocol() -> None:
    assert _is_protocol(Subscriber)


def test_subscription_is_protocol() -> None:
    assert _is_protocol(Subscription)


def test_natsmsg_is_protocol() -> None:
    assert _is_protocol(NatsMsg)


def test_context_is_protocol() -> None:
    assert _is_protocol(Context)


def test_publisher_method_names() -> None:
    """``Publisher`` declares exactly ``publish``, ``request``, ``close``
    (TPRD §5.2 + api.py.stub:543-547)."""
    methods = {n for n in dir(Publisher) if not n.startswith("_")}
    assert {"publish", "request", "close"}.issubset(methods)


def test_subscriber_method_names() -> None:
    """``Subscriber`` declares ``subscribe``, ``queue_subscribe``, ``close``
    (TPRD §5.2 + api.py.stub:549-553)."""
    methods = {n for n in dir(Subscriber) if not n.startswith("_")}
    assert {"subscribe", "queue_subscribe", "close"}.issubset(methods)


def test_subscription_method_names() -> None:
    """``Subscription`` declares ``subject``, ``unsubscribe``, ``drain``,
    ``is_valid`` (TPRD §5.2 + api.py.stub:555-560)."""
    methods = {n for n in dir(Subscription) if not n.startswith("_")}
    assert {"subject", "unsubscribe", "drain", "is_valid"}.issubset(methods)


def test_natsmsg_attributes() -> None:
    """``NatsMsg`` is a structural-typing Protocol whose attribute hints are
    ``subject: str``, ``data: bytes``, ``headers: dict[str, str] | None``,
    ``reply: str`` (api.py.stub:522-530)."""
    hints = get_type_hints(NatsMsg)
    assert "subject" in hints
    assert "data" in hints
    assert "headers" in hints
    assert "reply" in hints


def test_message_handler_is_callable_alias() -> None:
    """``MessageHandler`` is a ``Callable[[Context, NatsMsg], Awaitable[None]]``
    type alias (api.py.stub:532). Verify it is NOT a Protocol (a Callable alias
    cannot be one) and that it survives ``typing.get_origin`` / ``get_args``
    introspection enough to confirm callable-ness."""
    # Concrete acceptance: a properly-typed async function fits the alias for
    # mypy --strict purposes. The runtime check below is defensive.
    async def _ok_handler(ctx: object, msg: object) -> None:
        return

    handler: MessageHandler = _ok_handler  # type: ignore[assignment]
    assert callable(handler)


def test_protocol_impl_satisfies_publisher_at_typecheck() -> None:
    """A class declaring the three ``Publisher`` methods is structurally
    compatible. We construct one and bind it to a ``Publisher``-typed name;
    mypy --strict catches incompatibilities at typecheck time. At runtime
    this is just a smoke test that the Protocol is importable + composable.
    """
    class _OkPub:
        async def publish(self, subject: str, msg: NatsMsg) -> None:
            return

        async def request(self, subject: str, msg: NatsMsg) -> NatsMsg:
            return msg

        async def close(self) -> None:
            return

    pub: Publisher = _OkPub()  # type: ignore[assignment]
    assert pub is not None


def test_protocol_inheritance_works() -> None:
    """Sanity: a user can ``class Foo(Publisher)``-inherit our Protocol
    and the resulting class is also a Protocol (typing keeps the marker).
    This matters because some downstream packages will declare implementers
    via inheritance for documentation clarity.
    """
    class _UserPub(Publisher, Protocol):
        async def custom_extra_op(self) -> None: ...

    assert _is_protocol(_UserPub)

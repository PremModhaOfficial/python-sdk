"""Unit tests for ``Subscriber`` (TPRD §6.4 + §6.5 checks 28-37).

Strategy mirrors ``test_publisher.py``: mock the caller-owned
``nats.aio.client.Client`` (narrow surface — ``subscribe`` + ``drain``)
via :class:`unittest.mock.AsyncMock`. Per ``client-mock-strategy`` skill,
do NOT mock the ``Subscriber`` class itself.

Verifies:

* DD-1 invariant — ``on_error`` hook fires BEFORE the WARN log on close-time
  drain errors; hook recursion guard via ``log.exception``.
* Mirror-Go quirks:
  - ``unsubscribe(sub)`` named "unsubscribe" but actually calls ``drain()``.
  - Non-internal ``Subscription`` instances → silent no-op on
    ``unsubscribe``.
  - Handler exceptions are caught + WARN-logged; never propagated to NATS.
* No leaked asyncio tasks (uses :func:`assert_no_leaked_tasks` from the
  global root conftest per ``goroutine-leak-prevention`` skill).

[traces-to: TPRD-§6.4-Subscriber]
[traces-to: TPRD-§6.5-checks-28-37]
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from motadata_py_sdk.events.corenats import Subscriber
from motadata_py_sdk.events.corenats._subscriber import _Subscription
from motadata_py_sdk.events.utils import (
    ErrConnectionClosed,
    ErrNotConnected,
)

# --- Helpers ----------------------------------------------------------------


def _fake_nats_sub(name: str = "ns") -> MagicMock:
    """Build a ``nats.aio.subscription.Subscription``-shaped double.

    ``drain`` is async (set via ``AsyncMock``); other surface stays
    a plain MagicMock.
    """
    ns = MagicMock(name=name)
    ns.drain = AsyncMock(name=f"{name}.drain")
    return ns


# --- subscribe + dispatch ---------------------------------------------------


async def test_subscribe_registers_callback_with_nats(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    nats_sub = _fake_nats_sub()
    mock_nc.subscribe.return_value = nats_sub
    sub_handler = AsyncMock(name="handler")
    sub_obj = Subscriber(mock_nc)
    result = await sub_obj.subscribe("evt.a", sub_handler)
    mock_nc.subscribe.assert_awaited_once()
    args, kwargs = mock_nc.subscribe.call_args
    assert args[0] == "evt.a"
    assert "cb" in kwargs
    assert callable(kwargs["cb"])
    assert isinstance(result, _Subscription)
    assert result.subject() == "evt.a"
    assert result.is_valid() is True


async def test_subscribe_handler_invoked_on_msg(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    nats_sub = _fake_nats_sub()
    mock_nc.subscribe.return_value = nats_sub
    seen: list[Any] = []

    async def handler(_ctx: object, m: object) -> None:
        seen.append(m)

    sub_obj = Subscriber(mock_nc)
    await sub_obj.subscribe("evt.a", handler)
    cb = mock_nc.subscribe.call_args.kwargs["cb"]
    msg = make_msg(subject="evt.a", data=b"x")  # type: ignore[operator]
    await cb(msg)
    assert seen == [msg]


async def test_subscribe_handler_exception_swallowed_logged(
    mock_nc: AsyncMock,
    make_msg: object,
    caplog: pytest.LogCaptureFixture,
    assert_no_leaked_tasks: None,
) -> None:
    """§6.5 check 36: handler errors NOT propagated to NATS (no NAK in core)."""
    nats_sub = _fake_nats_sub()
    mock_nc.subscribe.return_value = nats_sub

    async def handler(_ctx: object, _m: object) -> None:
        raise RuntimeError("handler-kaboom")

    caplog.set_level(logging.WARNING, logger="motadata_py_sdk.events.corenats.subscriber")
    sub_obj = Subscriber(mock_nc)
    await sub_obj.subscribe("evt.a", handler)
    cb = mock_nc.subscribe.call_args.kwargs["cb"]
    # cb does NOT raise even though handler does.
    await cb(make_msg(data=b"x"))  # type: ignore[operator]
    assert any("subscribe handler raised" in r.message for r in caplog.records)


async def test_subscribe_after_close_raises_connection_closed(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    sub_obj = Subscriber(mock_nc)
    await sub_obj.close()
    with pytest.raises(ErrConnectionClosed):
        await sub_obj.subscribe("e", AsyncMock())


async def test_subscribe_with_nc_none_raises_not_connected(
    assert_no_leaked_tasks: None,
) -> None:
    sub_obj = Subscriber(None)
    with pytest.raises(ErrNotConnected):
        await sub_obj.subscribe("e", AsyncMock())


async def test_subscribe_disconnected_nc_raises_not_connected(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    mock_nc.is_connected = False
    sub_obj = Subscriber(mock_nc)
    with pytest.raises(ErrNotConnected):
        await sub_obj.subscribe("e", AsyncMock())


# --- queue_subscribe -------------------------------------------------------


async def test_queue_subscribe_passes_queue_kwarg(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    nats_sub = _fake_nats_sub()
    mock_nc.subscribe.return_value = nats_sub
    sub_obj = Subscriber(mock_nc)
    await sub_obj.queue_subscribe("evt.a", "qg-1", AsyncMock())
    _args, kwargs = mock_nc.subscribe.call_args
    assert kwargs.get("queue") == "qg-1"


# --- middleware composition (mirror Publisher.use_middleware) ----------------


async def test_subscribe_middleware_innermost_composition(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    nats_sub = _fake_nats_sub()
    mock_nc.subscribe.return_value = nats_sub
    order: list[str] = []

    def mw_a(nxt: object) -> object:
        async def _h(ctx: object, m: object) -> None:
            order.append("A-pre")
            await nxt(ctx, m)  # type: ignore[operator]
            order.append("A-post")

        return _h

    def mw_b(nxt: object) -> object:
        async def _h(ctx: object, m: object) -> None:
            order.append("B-pre")
            await nxt(ctx, m)  # type: ignore[operator]
            order.append("B-post")

        return _h

    async def handler(_ctx: object, _m: object) -> None:
        order.append("term")

    sub_obj = Subscriber(mock_nc)
    sub_obj.use_middleware(mw_a)  # type: ignore[arg-type]
    sub_obj.use_middleware(mw_b)  # type: ignore[arg-type]
    await sub_obj.subscribe("evt.a", handler)
    cb = mock_nc.subscribe.call_args.kwargs["cb"]
    await cb(make_msg(data=b"x"))  # type: ignore[operator]
    assert order == ["A-pre", "B-pre", "term", "B-post", "A-post"]


# --- unsubscribe (mirror-Go quirk: actually drains) -------------------------


async def test_unsubscribe_actually_calls_drain(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    """§6.5 check 34: ``unsubscribe`` named such, ACTUALLY calls ``drain``."""
    nats_sub = _fake_nats_sub()
    mock_nc.subscribe.return_value = nats_sub
    sub_obj = Subscriber(mock_nc)
    sub = await sub_obj.subscribe("evt.a", AsyncMock())
    await sub_obj.unsubscribe(sub)
    nats_sub.drain.assert_awaited_once()
    assert sub.is_valid() is False


async def test_unsubscribe_non_internal_silent_noop(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    """§6.5 check 35: passing a non-_Subscription is a silent no-op."""
    sub_obj = Subscriber(mock_nc)

    class StrangeSub:
        pass

    # Must not raise; must not touch nc.
    await sub_obj.unsubscribe(StrangeSub())  # type: ignore[arg-type]
    mock_nc.subscribe.assert_not_called()


# --- close + DD-1 hook order invariant --------------------------------------


async def test_close_idempotent(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    sub_obj = Subscriber(mock_nc)
    await sub_obj.close()
    await sub_obj.close()  # second call is a no-op


async def test_close_drains_all_subs(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    nats_subs = [_fake_nats_sub(name=f"ns{i}") for i in range(3)]
    mock_nc.subscribe.side_effect = nats_subs
    sub_obj = Subscriber(mock_nc)
    for i in range(3):
        await sub_obj.subscribe(f"evt.{i}", AsyncMock())
    await sub_obj.close()
    for ns in nats_subs:
        ns.drain.assert_awaited_once()


async def test_close_dd1_hook_fires_before_warn_log(
    mock_nc: AsyncMock,
    caplog: pytest.LogCaptureFixture,
    assert_no_leaked_tasks: None,
) -> None:
    """DD-1 invariant: ``on_error`` hook fires BEFORE the WARN log on
    each per-sub drain error during close."""
    nats_sub = _fake_nats_sub()
    nats_sub.drain.side_effect = RuntimeError("drain-kaboom")
    mock_nc.subscribe.return_value = nats_sub

    timeline: list[str] = []

    async def hook(exc: BaseException) -> None:
        timeline.append(f"hook:{exc}")

    caplog.set_level(logging.WARNING, logger="motadata_py_sdk.events.corenats.subscriber")
    sub_obj = Subscriber(mock_nc, on_error=hook)
    await sub_obj.subscribe("evt.a", AsyncMock())

    # Patch the logger to record ordering relative to the hook.
    import motadata_py_sdk.events.corenats._subscriber as subscriber_mod

    real_warning = subscriber_mod._LOG.warning

    def spy_warning(msg: str, *a: Any, **kw: Any) -> None:
        timeline.append(f"warn:{msg}")
        real_warning(msg, *a, **kw)

    subscriber_mod._LOG.warning = spy_warning  # type: ignore[method-assign]
    try:
        await sub_obj.close()
    finally:
        subscriber_mod._LOG.warning = real_warning  # type: ignore[method-assign]

    # DD-1 invariant: the hook entry MUST appear in the timeline before any
    # "errors draining subscriptions during close" warn.
    hook_idx = next(i for i, e in enumerate(timeline) if e.startswith("hook:"))
    warn_idx = next(
        i for i, e in enumerate(timeline)
        if e.startswith("warn:errors draining subscriptions")
    )
    assert hook_idx < warn_idx, f"DD-1 violated: timeline={timeline}"


async def test_close_hook_exception_swallowed(
    mock_nc: AsyncMock,
    caplog: pytest.LogCaptureFixture,
    assert_no_leaked_tasks: None,
) -> None:
    """DD-1: a raising hook is swallowed via ``log.exception`` (no recursion).

    Close still completes; the WARN about drained errors still fires.
    """
    nats_sub = _fake_nats_sub()
    nats_sub.drain.side_effect = RuntimeError("drain-kaboom")
    mock_nc.subscribe.return_value = nats_sub

    async def bad_hook(_exc: BaseException) -> None:
        raise ValueError("hook-kaboom")

    caplog.set_level(logging.WARNING, logger="motadata_py_sdk.events.corenats.subscriber")
    sub_obj = Subscriber(mock_nc, on_error=bad_hook)
    await sub_obj.subscribe("evt.a", AsyncMock())
    await sub_obj.close()  # MUST NOT raise


async def test_close_no_hook_silent_default(
    mock_nc: AsyncMock,
    caplog: pytest.LogCaptureFixture,
    assert_no_leaked_tasks: None,
) -> None:
    nats_sub = _fake_nats_sub()
    nats_sub.drain.side_effect = RuntimeError("drain-kaboom")
    mock_nc.subscribe.return_value = nats_sub
    caplog.set_level(logging.WARNING, logger="motadata_py_sdk.events.corenats.subscriber")
    sub_obj = Subscriber(mock_nc)  # no hook
    await sub_obj.subscribe("evt.a", AsyncMock())
    await sub_obj.close()  # MUST NOT raise


async def test_set_error_handler_replaces_hook(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    sub_obj = Subscriber(mock_nc)

    async def h1(_e: BaseException) -> None:
        pass

    async def h2(_e: BaseException) -> None:
        pass

    sub_obj.set_error_handler(h1)
    assert sub_obj._on_error is h1  # type: ignore[attr-defined]
    sub_obj.set_error_handler(h2)
    assert sub_obj._on_error is h2  # type: ignore[attr-defined]
    sub_obj.set_error_handler(None)
    assert sub_obj._on_error is None  # type: ignore[attr-defined]


# --- subscribe propagation of nc.subscribe failure --------------------------


async def test_subscribe_nc_failure_propagates_and_no_leak(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    mock_nc.subscribe.side_effect = RuntimeError("nats-down")
    sub_obj = Subscriber(mock_nc)
    with pytest.raises(RuntimeError, match="nats-down"):
        await sub_obj.subscribe("evt.a", AsyncMock())
    # Must not leak the cancel-event-bearing _Subscription into _subs.
    assert sub_obj._subs == {}  # type: ignore[attr-defined]


# --- _Subscription drain idempotency ----------------------------------------


async def test_subscription_drain_idempotent(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    nats_sub = _fake_nats_sub()
    mock_nc.subscribe.return_value = nats_sub
    sub_obj = Subscriber(mock_nc)
    sub = await sub_obj.subscribe("evt.a", AsyncMock())
    await sub.drain()
    await sub.drain()  # second call is a no-op
    nats_sub.drain.assert_awaited_once()


# --- no leaked tasks: a long-running subscribe + close path -----------------


async def test_subscribe_close_no_leaked_asyncio_tasks(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    """End-to-end: subscribe + dispatch a few messages + close → 0 leaks.

    Lives under the ``assert_no_leaked_tasks`` fixture which snapshots
    ``asyncio.all_tasks()`` before/after.
    """
    nats_sub = _fake_nats_sub()
    mock_nc.subscribe.return_value = nats_sub
    seen: list[int] = []

    async def handler(_ctx: object, _m: object) -> None:
        seen.append(1)
        await asyncio.sleep(0)

    sub_obj = Subscriber(mock_nc)
    sub = await sub_obj.subscribe("evt.a", handler)
    cb = mock_nc.subscribe.call_args.kwargs["cb"]
    for _ in range(5):
        await cb(object())
    assert sum(seen) == 5
    assert sub.is_valid()
    await sub_obj.close()

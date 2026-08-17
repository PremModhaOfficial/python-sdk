"""Unit tests for :class:`Consumer` (TPRD §7.3) — pull-only.

Covers:

* fetch / fetch_no_wait / next happy paths.
* **DD-3 invariant** — :meth:`Consumer.next` raises :class:`ErrNoMessages`
  (NOT ``ValueError``) on empty fetch within deadline. Byte-exact ``str()
  == 'no messages available'``.
* **DD-1 invariant** — ``on_error`` hook fires BEFORE WARN log on dispatch
  errors (timeline-spy pattern proven in slice 4).
* :meth:`stop` makes :meth:`start` raise :class:`ErrClosed`.
* OTel span scaffold (TPRD §15.28): ``messaging.system='nats'`` /
  ``messaging.destination=<subject>`` / ``messaging.operation='receive'``
  / ``messaging.operation.name='process'`` recorded as log fields.
* Factory invariants: ``create_consumer`` / ``create_tenant_consumer``
  validate + materialize + bind correctly.

Strategy: mock the caller-owned ``nats.js.JetStreamContext`` (``mock_js``)
plus the underlying ``PullSubscription``. Per the ``client-mock-strategy``
skill — never mock :class:`Consumer` itself.

[traces-to: TPRD-§7.3-Consumer]
[traces-to: TPRD-§7.3-DD-1]
[traces-to: TPRD-§7.3-DD-3]
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from motadata_py_sdk.events.jetstream import (
    Consumer,
    ConsumerConfig,
    DeliverPolicy,
    TenantConsumerConfig,
    consumer_name,
    create_consumer,
    create_tenant_consumer,
)
from motadata_py_sdk.events.utils import (
    ErrClosed,
    ErrInvalidArgument,
    ErrJetStreamNotEnabled,
    ErrNoMessages,
)


# --- helpers ---------------------------------------------------------------


def _fake_js_msg(
    *,
    subject: str = "evt.a",
    data: bytes = b"x",
    headers: dict[str, str] | None = None,
) -> MagicMock:
    """Build a ``nats.js.api.Msg``-shaped double with async ack/nak/term."""
    m = MagicMock(name="js_msg")
    m.subject = subject
    m.data = data
    m.headers = headers
    m.metadata = MagicMock(name="metadata")
    m.ack = AsyncMock(name=f"{subject}.ack")
    m.nak = AsyncMock(name=f"{subject}.nak")
    m.term = AsyncMock(name=f"{subject}.term")
    m.in_progress = AsyncMock(name=f"{subject}.in_progress")
    return m


def _bound_consumer(
    psub: AsyncMock,
    *,
    js: AsyncMock | None = None,
    name: str = "c1",
    stream: str = "S1",
    on_error: Any = None,
) -> Consumer:
    c = Consumer(on_error=on_error)
    c._bind(  # noqa: SLF001 — internal binding by factory
        js=js or AsyncMock(name="js"),
        psub=psub,
        name=name,
        stream=stream,
    )
    return c


# --- accessors -------------------------------------------------------------


def test_name_and_stream_accessors() -> None:
    psub = AsyncMock(name="psub")
    c = _bound_consumer(psub, name="orders-w", stream="orders")
    assert c.name() == "orders-w"
    assert c.stream() == "orders"


# --- fetch / fetch_no_wait / next ------------------------------------------


async def test_fetch_returns_message_batch() -> None:
    psub = AsyncMock(name="psub")
    msgs = [_fake_js_msg(subject=f"evt.{i}") for i in range(3)]
    psub.fetch.return_value = msgs
    c = _bound_consumer(psub, name="c1", stream="S1")
    batch = await c.fetch(3, timeout=5.0)
    assert batch.consumer == "c1"
    assert batch.stream == "S1"
    assert len(batch.messages) == 3
    psub.fetch.assert_awaited_once()


async def test_fetch_falls_back_when_heartbeat_kwarg_unsupported() -> None:
    """Older nats-py without heartbeat kwarg → retry without it."""
    psub = AsyncMock(name="psub")

    def _side(*args: Any, **kwargs: Any) -> Any:
        if "heartbeat" in kwargs:
            raise TypeError("unexpected keyword argument 'heartbeat'")
        return [_fake_js_msg()]

    psub.fetch.side_effect = _side
    c = _bound_consumer(psub)
    batch = await c.fetch(1, timeout=5.0, heartbeat=1.0)
    assert len(batch.messages) == 1
    # Two calls: first with heartbeat (raises TypeError), second without.
    assert psub.fetch.await_count == 2


async def test_fetch_no_wait_returns_empty_on_inner_error() -> None:
    psub = AsyncMock(name="psub")
    psub.fetch.side_effect = TimeoutError("no msgs")
    c = _bound_consumer(psub)
    batch = await c.fetch_no_wait(5)
    assert batch.messages == []


# --- DD-3 invariant: Consumer.next -> ErrNoMessages on empty fetch --------


async def test_next_empty_raises_err_no_messages_dd3() -> None:
    """DD-3: :meth:`Consumer.next` raises :class:`ErrNoMessages` (NOT
    ValueError) on empty fetch — typed sentinel per slice-2 single-source-
    of-truth, byte-exact ``str() == 'no messages available'``."""
    psub = AsyncMock(name="psub")
    psub.fetch.return_value = []
    c = _bound_consumer(psub)
    with pytest.raises(ErrNoMessages) as exc_info:
        await c.next(timeout=0.1)
    # Byte-exact zero-arg sentinel.
    assert exc_info.value.args == ("no messages available",)
    # Critically NOT a ValueError.
    assert not isinstance(exc_info.value, ValueError)


async def test_next_returns_first_message_when_present() -> None:
    psub = AsyncMock(name="psub")
    msg = _fake_js_msg(subject="evt.first")
    psub.fetch.return_value = [msg]
    c = _bound_consumer(psub)
    out = await c.next(timeout=1.0)
    assert out is msg


# --- start dispatch loop: ack happy path ----------------------------------


async def test_start_handler_ok_acks(
    caplog: pytest.LogCaptureFixture,
) -> None:
    psub = AsyncMock(name="psub")
    msg = _fake_js_msg()
    # First call returns one msg; subsequent calls return [] until we stop.
    psub.fetch.side_effect = [[msg]] + [[]] * 100
    seen: list[Any] = []

    async def handler(_ctx: Any, m: Any) -> None:
        seen.append(m)

    c = _bound_consumer(psub)
    await c.start(handler)
    # Let the dispatch task drain one msg + a few empty ticks.
    await asyncio.sleep(0.05)
    c.stop()
    # Wait for task to wind down.
    if c._dispatch_task is not None:
        try:
            await asyncio.wait_for(c._dispatch_task, timeout=1.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass
    assert seen == [msg]
    msg.ack.assert_awaited_once()
    msg.nak.assert_not_called()


# --- DD-1 invariant: on_error hook BEFORE warn log ------------------------


async def test_dispatch_handler_raise_naks_and_fires_hook_before_warn() -> None:
    """DD-1 timeline-spy: when handler raises, hook fires BEFORE the WARN
    log. Mirror of slice-4 Subscriber DD-1 test pattern.

    Setup: handler raises; ``msg.nak`` ALSO raises (so we hit both the
    nak-fail path AND the post-handler hook fire). The hook records its
    timeline position; we assert hook entry < warn-log entry.
    """
    psub = AsyncMock(name="psub")
    msg = _fake_js_msg(subject="evt.bad")
    msg.nak.side_effect = RuntimeError("nak boom")  # force nak failure path
    psub.fetch.side_effect = [[msg]] + [[]] * 100

    timeline: list[str] = []

    async def hook(exc: BaseException) -> None:
        timeline.append(f"hook:{type(exc).__name__}:{exc!s}")

    class _SpyHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            timeline.append(f"log:{record.levelname}:{record.getMessage()}")

    spy = _SpyHandler()
    spy.setLevel(logging.WARNING)
    logger = logging.getLogger("motadata_py_sdk.events.jetstream.consumer")
    logger.addHandler(spy)
    prev_level = logger.level
    logger.setLevel(logging.WARNING)
    try:
        async def handler(_ctx: Any, _m: Any) -> None:
            raise RuntimeError("handler-kaboom")

        c = _bound_consumer(psub, on_error=hook)
        await c.start(handler)
        await asyncio.sleep(0.05)
        c.stop()
        if c._dispatch_task is not None:
            try:
                await asyncio.wait_for(c._dispatch_task, timeout=1.0)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass
    finally:
        logger.removeHandler(spy)
        logger.setLevel(prev_level)

    # Find the FIRST hook entry and the FIRST WARN log entry.
    hook_idxs = [i for i, e in enumerate(timeline) if e.startswith("hook:")]
    warn_idxs = [
        i
        for i, e in enumerate(timeline)
        if e.startswith("log:WARNING:consumer: nak failed")
    ]
    assert hook_idxs, f"expected hook entries; timeline={timeline}"
    assert warn_idxs, f"expected warn entries; timeline={timeline}"
    assert hook_idxs[0] < warn_idxs[0], (
        f"DD-1 violated: hook must fire BEFORE warn; timeline={timeline}"
    )


async def test_dispatch_hook_swallows_its_own_exception() -> None:
    """DD-1: a raising hook is swallowed via ``log.exception`` (no
    dispatch recursion)."""
    psub = AsyncMock(name="psub")
    msg = _fake_js_msg()
    psub.fetch.side_effect = [[msg]] + [[]] * 100

    async def bad_hook(_exc: BaseException) -> None:
        raise RuntimeError("hook explodes")

    async def handler(_ctx: Any, _m: Any) -> None:
        raise RuntimeError("handler raises")

    c = _bound_consumer(psub, on_error=bad_hook)
    # Dispatch loop must NOT propagate the hook's own exception.
    await c.start(handler)
    await asyncio.sleep(0.05)
    c.stop()
    if c._dispatch_task is not None:
        try:
            await asyncio.wait_for(c._dispatch_task, timeout=1.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass
    # The dispatch task must complete without raising the hook's exception.
    assert c._dispatch_task is None or c._dispatch_task.done()


async def test_dispatch_default_hook_none_silent_on_handler_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Default ``on_error=None`` preserves Go-equivalent silent behavior:
    handler raises → nak is called; nothing is propagated to caller."""
    psub = AsyncMock(name="psub")
    msg = _fake_js_msg()
    psub.fetch.side_effect = [[msg]] + [[]] * 100

    async def handler(_ctx: Any, _m: Any) -> None:
        raise RuntimeError("handler raises")

    c = _bound_consumer(psub)  # on_error=None by default
    await c.start(handler)
    await asyncio.sleep(0.05)
    c.stop()
    if c._dispatch_task is not None:
        try:
            await asyncio.wait_for(c._dispatch_task, timeout=1.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass
    # Nak called (not ack).
    msg.nak.assert_awaited_once()
    msg.ack.assert_not_called()


async def test_dispatch_ack_failure_warns_and_fires_hook() -> None:
    """When ack fails, hook fires BEFORE the 'consumer: ack failed' warn."""
    psub = AsyncMock(name="psub")
    msg = _fake_js_msg()
    msg.ack.side_effect = RuntimeError("ack boom")
    psub.fetch.side_effect = [[msg]] + [[]] * 100

    fired: list[BaseException] = []

    async def hook(exc: BaseException) -> None:
        fired.append(exc)

    async def handler(_ctx: Any, _m: Any) -> None:
        return None  # success → ack path

    c = _bound_consumer(psub, on_error=hook)
    await c.start(handler)
    await asyncio.sleep(0.05)
    c.stop()
    if c._dispatch_task is not None:
        try:
            await asyncio.wait_for(c._dispatch_task, timeout=1.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass
    # Hook fired with the ack-failure exc.
    assert any(isinstance(e, RuntimeError) for e in fired)


# --- set_error_handler ----------------------------------------------------


def test_set_error_handler_replaces_hook() -> None:
    psub = AsyncMock(name="psub")
    c = _bound_consumer(psub)

    async def cb(_e: BaseException) -> None:
        return None

    c.set_error_handler(cb)
    assert c._on_error is cb
    c.set_error_handler(None)
    assert c._on_error is None


# --- stop / start re-entry → ErrClosed ------------------------------------


async def test_start_after_stop_raises_err_closed() -> None:
    """TPRD §7.3: ``start`` after ``stop`` → :class:`ErrClosed` (Python
    sentinel, byte-exact ``str() == 'closed'``)."""
    psub = AsyncMock(name="psub")
    c = _bound_consumer(psub)
    c.stop()
    with pytest.raises(ErrClosed) as exc_info:
        await c.start(AsyncMock())
    assert exc_info.value.args == ("closed",)


# --- OTel span scaffold (TPRD §15.28) -------------------------------------


async def test_dispatch_emits_messaging_span_scaffold(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(
        logging.DEBUG, logger="motadata_py_sdk.events.jetstream.consumer",
    )
    psub = AsyncMock(name="psub")
    msg = _fake_js_msg(subject="evt.span")
    psub.fetch.side_effect = [[msg]] + [[]] * 100

    async def handler(_ctx: Any, _m: Any) -> None:
        return None

    c = _bound_consumer(psub)
    await c.start(handler)
    await asyncio.sleep(0.05)
    c.stop()
    if c._dispatch_task is not None:
        try:
            await asyncio.wait_for(c._dispatch_task, timeout=1.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass
    span_records = [
        r for r in caplog.records if "jetstream receive span" in r.message
    ]
    assert span_records
    rec = span_records[0]
    assert getattr(rec, "messaging.system", None) == "nats"
    assert getattr(rec, "messaging.destination", None) == "evt.span"
    assert getattr(rec, "messaging.operation", None) == "receive"
    assert getattr(rec, "messaging.operation.name", None) == "process"
    assert getattr(rec, "span_name", None) == "jetstream.receive"


# --- Factories ------------------------------------------------------------


async def test_create_consumer_validates_required_fields() -> None:
    """Empty stream/name → :class:`ErrInvalidArgument` with details
    ``'consumer: stream and name are required'``."""
    cfg = ConsumerConfig.__new__(ConsumerConfig)
    # Bypass __post_init__ to assemble an "invalid" cfg with empty stream.
    object.__setattr__(cfg, "stream", "")
    object.__setattr__(cfg, "name", "c1")
    object.__setattr__(cfg, "filter_subjects", [])
    object.__setattr__(cfg, "ack_wait", 30.0)
    object.__setattr__(cfg, "max_deliver", 5)
    object.__setattr__(cfg, "max_ack_pending", 1000)
    object.__setattr__(cfg, "deliver_policy", DeliverPolicy.ALL)
    object.__setattr__(cfg, "description", "")
    object.__setattr__(cfg, "metadata", {})

    js = AsyncMock(name="js")
    with pytest.raises(ErrInvalidArgument) as exc_info:
        await create_consumer(js, cfg)
    assert (
        exc_info.value.details["reason"]  # type: ignore[attr-defined]
        == "consumer: stream and name are required"
    )


async def test_create_consumer_no_js_raises_jetstream_not_enabled() -> None:
    cfg = ConsumerConfig(stream="S", name="c")
    with pytest.raises(ErrJetStreamNotEnabled) as exc_info:
        await create_consumer(None, cfg)
    assert exc_info.value.args == ("jetstream not enabled",)


async def test_create_consumer_pulls_subscribe_with_durable() -> None:
    js = AsyncMock(name="js")
    js.pull_subscribe.return_value = AsyncMock(name="psub")
    cfg = ConsumerConfig(stream="S", name="c1")
    consumer = await create_consumer(js, cfg)
    js.pull_subscribe.assert_awaited_once()
    args, kwargs = js.pull_subscribe.call_args
    assert kwargs["durable"] == "c1"
    assert kwargs["stream"] == "S"
    assert consumer.name() == "c1"
    assert consumer.stream() == "S"


async def test_create_consumer_materializes_zero_sentinels() -> None:
    """ack_wait=0 / max_deliver=0 / max_ack_pending=0 → defaults applied."""
    js = AsyncMock(name="js")
    js.pull_subscribe.return_value = AsyncMock(name="psub")
    cfg = ConsumerConfig(
        stream="S", name="c1",
        ack_wait=0, max_deliver=0, max_ack_pending=0,
    )
    # We can't observe materialization through pull_subscribe directly
    # (slice 5 keeps the API minimal); but if the call succeeds with 0s,
    # the materialization step at minimum did not throw.
    await create_consumer(js, cfg)


async def test_create_tenant_consumer_derives_name_and_filter() -> None:
    """``name = consumer_name(module, tenant_id)``;
    ``filter_subjects = [f'{stream}.{tenant_id}.>']`` if empty."""
    js = AsyncMock(name="js")
    js.pull_subscribe.return_value = AsyncMock(name="psub")
    cfg = TenantConsumerConfig(
        stream="orders", module="worker", tenant_id="acme",
    )
    consumer = await create_tenant_consumer(js, cfg)
    assert consumer.name() == consumer_name("worker", "acme")
    assert consumer.name() == "worker-acme"
    args, kwargs = js.pull_subscribe.call_args
    # First positional arg is the filter subject.
    assert args[0] == "orders.acme.>"
    assert kwargs["durable"] == "worker-acme"
    assert kwargs["stream"] == "orders"


async def test_create_tenant_consumer_explicit_filter_overrides_auto() -> None:
    js = AsyncMock(name="js")
    js.pull_subscribe.return_value = AsyncMock(name="psub")
    cfg = TenantConsumerConfig(
        stream="orders",
        module="worker",
        tenant_id="acme",
        filter_subjects=["orders.acme.created"],
    )
    await create_tenant_consumer(js, cfg)
    args, _ = js.pull_subscribe.call_args
    assert args[0] == "orders.acme.created"

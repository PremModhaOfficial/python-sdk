"""Unit tests for :class:`JsPublisher` (TPRD §7.2).

Strategy: mock both ``nats.aio.client.Client`` (``mock_nc``) and
``nats.js.JetStreamContext`` (``mock_js``). Asserts:

* ``publish`` returns :class:`PubAck` (NOT ``None``) — design DD-2 carve-out.
* ``publish`` enforces ``max_payload`` (TPRD §7.2 — divergence from core
  Publisher which stores-but-not-enforces).
* ``publish`` validation order: closed → subject → msg → js → max_payload.
* ``publish_async`` returns an ``asyncio.Future`` resolving to PubAck.
* ``publish_async`` mirror-Go gap: NO pre-validation (subject/msg/payload
  failures surface through the future, not the call).
* OTel span scaffolding (TPRD §15.28): publish + publish_async emit
  ``messaging.system='nats'``, ``messaging.destination=<subject>``,
  ``messaging.operation='publish'`` as log fields (slice 9 wires the live
  span).
* Sentinels are zero-arg byte-exact (slice-4 contract).

[traces-to: TPRD-§7.2-Publisher]
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from motadata_py_sdk.events.core import Context, NatsMsg
from motadata_py_sdk.events.jetstream._js_publisher import JsPublisher, PubAck
from motadata_py_sdk.events.utils import (
    ErrConnectionClosed,
    ErrInvalidMessage,
    ErrInvalidSubject,
    ErrJetStreamNotEnabled,
    ErrMessageTooLarge,
    ErrPublishFailed,
)


def _make_pub(
    mock_nc: AsyncMock,
    mock_js: AsyncMock,
    *,
    max_payload: int = 1 << 20,
) -> JsPublisher:
    return JsPublisher(nc=mock_nc, js=mock_js, max_payload=max_payload)


def _attach_pub_ack(
    mock_js: AsyncMock,
    *,
    stream: str = "S1",
    seq: int = 42,
    domain: str = "",
) -> MagicMock:
    ack = MagicMock(name="pub_ack")
    ack.stream = stream
    ack.seq = seq
    ack.domain = domain
    mock_js.publish.return_value = ack
    return ack


# --- happy path ------------------------------------------------------------


async def test_publish_returns_pub_ack(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    _attach_pub_ack(mock_js, stream="orders", seq=99, domain="hub")
    pub = _make_pub(mock_nc, mock_js)
    msg = make_msg(data=b"payload")  # type: ignore[operator]
    ack = await pub.publish("orders.created", msg)
    assert isinstance(ack, PubAck)
    assert ack.stream == "orders"
    assert ack.sequence == 99
    assert ack.domain == "hub"
    mock_js.publish.assert_awaited_once()


async def test_publish_mutates_msg_subject(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    """Mirror Go: publish overwrites msg.subject with the call-site subject."""
    _attach_pub_ack(mock_js)
    pub = _make_pub(mock_nc, mock_js)
    msg = make_msg(subject="caller-set", data=b"x")  # type: ignore[operator]
    await pub.publish("evt.real", msg)
    assert msg.subject == "evt.real"


async def test_publish_forwards_headers(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    _attach_pub_ack(mock_js)
    pub = _make_pub(mock_nc, mock_js)
    msg = make_msg(  # type: ignore[operator]
        data=b"x",
        headers={"Nats-Msg-Id": "abc", "X-Tenant-ID": "t1"},
    )
    await pub.publish("evt.a", msg)
    _, kwargs = mock_js.publish.call_args
    assert kwargs["headers"] == {"Nats-Msg-Id": "abc", "X-Tenant-ID": "t1"}


# --- validation table ------------------------------------------------------


async def test_publish_after_close_raises_connection_closed(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    pub = _make_pub(mock_nc, mock_js)
    await pub.close()
    with pytest.raises(ErrConnectionClosed) as exc_info:
        await pub.publish("evt.a", make_msg(data=b"x"))  # type: ignore[operator]
    # Byte-exact zero-arg sentinel.
    assert exc_info.value.args == ("connection closed",)


async def test_publish_empty_subject_raises_invalid_subject(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    pub = _make_pub(mock_nc, mock_js)
    with pytest.raises(ErrInvalidSubject) as exc_info:
        await pub.publish("", make_msg(data=b"x"))  # type: ignore[operator]
    assert exc_info.value.args == ("invalid subject",)


async def test_publish_none_msg_raises_invalid_message(
    mock_nc: AsyncMock, mock_js: AsyncMock,
) -> None:
    pub = _make_pub(mock_nc, mock_js)
    with pytest.raises(ErrInvalidMessage) as exc_info:
        await pub.publish("evt.a", None)  # type: ignore[arg-type]
    assert exc_info.value.args == ("invalid message",)


async def test_publish_no_js_raises_jetstream_not_enabled(
    mock_nc: AsyncMock, make_msg: object,
) -> None:
    pub = JsPublisher(nc=mock_nc, js=None, max_payload=0)
    with pytest.raises(ErrJetStreamNotEnabled) as exc_info:
        await pub.publish("evt.a", make_msg(data=b"x"))  # type: ignore[operator]
    assert exc_info.value.args == ("jetstream not enabled",)


async def test_publish_oversized_raises_message_too_large(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    pub = _make_pub(mock_nc, mock_js, max_payload=128)
    msg = make_msg(data=b"x" * 129)  # type: ignore[operator]
    with pytest.raises(ErrMessageTooLarge) as exc_info:
        await pub.publish("evt.a", msg)
    # Byte-exact zero-arg per slice-4 contract.
    assert exc_info.value.args == ("message too large",)
    # And js was never called.
    mock_js.publish.assert_not_called()


async def test_publish_max_payload_zero_disables_check(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    _attach_pub_ack(mock_js)
    pub = _make_pub(mock_nc, mock_js, max_payload=0)
    await pub.publish("evt.a", make_msg(data=b"x" * 10_000))  # type: ignore[operator]
    mock_js.publish.assert_awaited_once()


async def test_publish_inner_error_translates_to_publish_failed(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger="motadata_py_sdk.events.jetstream.publisher")
    mock_js.publish.side_effect = RuntimeError("boom")
    pub = _make_pub(mock_nc, mock_js)
    with pytest.raises(ErrPublishFailed) as exc_info:
        await pub.publish("evt.a", make_msg(data=b"x"))  # type: ignore[operator]
    # Byte-exact + cause preserved.
    assert exc_info.value.args == ("publish failed",)
    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert any("jetstream publish failed" in r.message for r in caplog.records)


# --- OTel span scaffold (TPRD §15.28) --------------------------------------


async def test_publish_emits_messaging_system_attr(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Span scaffold: messaging.system / destination / operation surface
    as log-field attrs (slice-9 will wire the live span)."""
    caplog.set_level(logging.DEBUG, logger="motadata_py_sdk.events.jetstream.publisher")
    _attach_pub_ack(mock_js)
    pub = _make_pub(mock_nc, mock_js)
    await pub.publish("evt.a", make_msg(data=b"x"))  # type: ignore[operator]
    span_records = [r for r in caplog.records if "jetstream publish span" in r.message]
    assert span_records, "publish must emit a span scaffold log entry"
    rec = span_records[0]
    # extras live as attributes on the LogRecord
    assert getattr(rec, "messaging.system", None) == "nats"
    assert getattr(rec, "messaging.destination", None) == "evt.a"
    assert getattr(rec, "messaging.operation", None) == "publish"
    assert getattr(rec, "span_name", None) == "jetstream.publish"


# --- middleware ------------------------------------------------------------


async def test_publish_middleware_chain_runs_before_publish(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    """Middleware runs before js.publish; chain compose order matches
    corenats Publisher (innermost-first)."""
    _attach_pub_ack(mock_js)
    seen: list[str] = []

    def mw_a(nxt: Callable[[Context, NatsMsg], Awaitable[None]]) -> Callable[[Context, NatsMsg], Awaitable[None]]:
        async def wrap(ctx: Context, m: NatsMsg) -> None:
            seen.append("a-before")
            await nxt(ctx, m)
            seen.append("a-after")
        return wrap

    def mw_b(nxt: Callable[[Context, NatsMsg], Awaitable[None]]) -> Callable[[Context, NatsMsg], Awaitable[None]]:
        async def wrap(ctx: Context, m: NatsMsg) -> None:
            seen.append("b-before")
            await nxt(ctx, m)
            seen.append("b-after")
        return wrap

    pub = _make_pub(mock_nc, mock_js)
    pub.use_middleware(mw_a)
    pub.use_middleware(mw_b)
    await pub.publish("evt.a", make_msg(data=b"x"))  # type: ignore[operator]
    # mw_a is outermost (added first), mw_b innermost.
    assert seen == ["a-before", "b-before", "b-after", "a-after"]


# --- publish_async ---------------------------------------------------------


async def test_publish_async_returns_future_resolving_to_pub_ack(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    _attach_pub_ack(mock_js, stream="orders", seq=7, domain="hub")
    pub = _make_pub(mock_nc, mock_js)
    fut = pub.publish_async("evt.a", make_msg(data=b"x"))  # type: ignore[operator]
    assert isinstance(fut, asyncio.Future)
    ack = await fut
    assert isinstance(ack, PubAck)
    assert ack.stream == "orders"
    assert ack.sequence == 7
    assert ack.domain == "hub"


async def test_publish_async_after_close_future_set_with_connection_closed(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    pub = _make_pub(mock_nc, mock_js)
    await pub.close()
    fut = pub.publish_async("evt.a", make_msg(data=b"x"))  # type: ignore[operator]
    with pytest.raises(ErrConnectionClosed):
        await fut


async def test_publish_async_no_js_future_set_with_jetstream_not_enabled(
    mock_nc: AsyncMock, make_msg: object,
) -> None:
    pub = JsPublisher(nc=mock_nc, js=None, max_payload=0)
    fut = pub.publish_async("evt.a", make_msg(data=b"x"))  # type: ignore[operator]
    with pytest.raises(ErrJetStreamNotEnabled):
        await fut


async def test_publish_async_skips_pre_validation_mirror_go_gap(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
) -> None:
    """TPRD §7.2 known-issue: publish_async DOES NOT pre-validate.

    Empty subject does NOT raise on call; the inner JetStream layer
    surfaces the failure via the future.
    """
    mock_js.publish.side_effect = RuntimeError("subject empty")
    pub = _make_pub(mock_nc, mock_js)
    # Returning the future MUST NOT raise even with empty subject.
    fut = pub.publish_async("", make_msg(data=b"x"))  # type: ignore[operator]
    assert isinstance(fut, asyncio.Future)
    with pytest.raises(RuntimeError, match="subject empty"):
        await fut


async def test_publish_async_logs_inner_error(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """ERROR log 'async JetStream publish failed' on inner error."""
    caplog.set_level(logging.ERROR, logger="motadata_py_sdk.events.jetstream.publisher")
    mock_js.publish.side_effect = RuntimeError("boom")
    pub = _make_pub(mock_nc, mock_js)
    fut = pub.publish_async("evt.a", make_msg(data=b"x"))  # type: ignore[operator]
    with pytest.raises(RuntimeError):
        await fut
    assert any(
        "async JetStream publish failed" in r.message for r in caplog.records
    )


async def test_publish_async_emits_span_scaffold(
    mock_nc: AsyncMock, mock_js: AsyncMock, make_msg: object,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """publish_async also emits the messaging.* span scaffold."""
    caplog.set_level(logging.DEBUG, logger="motadata_py_sdk.events.jetstream.publisher")
    _attach_pub_ack(mock_js)
    pub = _make_pub(mock_nc, mock_js)
    await pub.publish_async("evt.async", make_msg(data=b"x"))  # type: ignore[operator]
    span_records = [
        r for r in caplog.records if "jetstream publish_async span" in r.message
    ]
    assert span_records
    rec = span_records[0]
    assert getattr(rec, "messaging.system", None) == "nats"
    assert getattr(rec, "messaging.destination", None) == "evt.async"
    assert getattr(rec, "messaging.operation", None) == "publish"


# --- close idempotency -----------------------------------------------------


async def test_close_is_idempotent(
    mock_nc: AsyncMock, mock_js: AsyncMock,
) -> None:
    pub = _make_pub(mock_nc, mock_js)
    await pub.close()
    await pub.close()  # second call: no-op, no raise
    # nc.flush should be called only on the FIRST close.
    assert mock_nc.flush.await_count == 1


async def test_close_swallows_flush_error(
    mock_nc: AsyncMock, mock_js: AsyncMock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="motadata_py_sdk.events.jetstream.publisher")
    mock_nc.flush.side_effect = RuntimeError("flush boom")
    pub = _make_pub(mock_nc, mock_js)
    # Must not raise.
    await pub.close()
    assert any(
        "flush on JsPublisher close failed" in r.message for r in caplog.records
    )


# --- PubAck dataclass shape -----------------------------------------------


def test_pub_ack_is_frozen_slots() -> None:
    """CONV-2: PubAck is frozen + slots."""
    ack = PubAck(stream="S", sequence=1, domain="")
    assert not hasattr(ack, "__dict__")
    with pytest.raises(Exception):
        ack.stream = "rebound"  # type: ignore[misc]

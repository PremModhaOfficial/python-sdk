"""Unit tests for ``Publisher`` (TPRD §6.2 + §6.5 checks 11-19).

Strategy per ``client-mock-strategy`` skill: mock the caller-owned
``nats.aio.client.Client`` (narrow interface) via ``AsyncMock``; do NOT mock
``Publisher`` itself.

Table-driven per ``pytest-table-tests`` skill where the cases are
homogeneous (error translation table); discrete behavioral checks stay as
named tests.

[traces-to: TPRD-§6.5-checks-11-19]
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from nats.errors import (
    ConnectionClosedError as _NatsConnectionClosedError,
)
from nats.errors import (
    NoRespondersError as _NatsNoRespondersError,
)
from nats.errors import (
    OutboundBufferLimitError as _NatsOutboundBufferLimitError,
)
from nats.errors import (
    TimeoutError as _NatsTimeoutError,
)

from motadata_py_sdk.events.corenats import (
    DEFAULT_FLUSH_TIMEOUT,
    DEFAULT_REQUEST_TIMEOUT,
    Publisher,
)
from motadata_py_sdk.events.utils import (
    ErrConnectionClosed,
    ErrNoReply,
    ErrNotConnected,
    ErrPublishFailed,
    ErrRequestTimeout,
)

# ---- §6.5 check 11 (publish empty subject / None msg) — partial: empty subj
# is a NATS-side check; we verify forward-pass.


async def test_publish_happy_path_invokes_nc_publish(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    pub = Publisher(mock_nc, max_payload=1024 * 1024)
    msg = make_msg(data=b"hello", headers={"X-Tenant-ID": "t1"}, reply="rs")  # type: ignore[operator]
    await pub.publish("evt.test", msg)
    mock_nc.publish.assert_awaited_once_with(
        "evt.test", b"hello", reply="rs", headers={"X-Tenant-ID": "t1"},
    )


# §6.5 check 13: publish overwrites msg.subject with argument.
async def test_publish_mutates_msg_subject_to_arg(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    pub = Publisher(mock_nc, max_payload=1024)
    msg = make_msg(subject="caller-set-subject", data=b"x")  # type: ignore[operator]
    await pub.publish("override.subject", msg)
    assert msg.subject == "override.subject"  # type: ignore[attr-defined]


# §6.5 check 12: after close, publish + request return ErrConnectionClosed.
async def test_publish_after_close_raises_connection_closed(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    pub = Publisher(mock_nc, max_payload=1024)
    await pub.close()
    with pytest.raises(ErrConnectionClosed):
        await pub.publish("evt.test", make_msg(data=b"x"))  # type: ignore[operator]
    mock_nc.publish.assert_not_called()


async def test_request_after_close_raises_connection_closed(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    pub = Publisher(mock_nc, max_payload=1024)
    await pub.close()
    with pytest.raises(ErrConnectionClosed):
        await pub.request("evt.test", make_msg(data=b"x"))  # type: ignore[operator]
    mock_nc.request.assert_not_called()


# Publisher with nc=None → ErrNotConnected on every I/O method.
async def test_publish_with_nc_none_raises_not_connected(
    make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    pub = Publisher(None, max_payload=1024)
    with pytest.raises(ErrNotConnected):
        await pub.publish("e", make_msg(data=b"x"))  # type: ignore[operator]


# §6.5 check 14: request translates nats.ErrTimeout → ErrRequestTimeout.
# §6.5 check 15: request translates nats.ErrNoResponders → ErrNoReply.
@pytest.mark.parametrize(
    ("nats_err_cls", "sdk_err_cls"),
    [
        (_NatsTimeoutError, ErrRequestTimeout),
        (_NatsNoRespondersError, ErrNoReply),
        (_NatsConnectionClosedError, ErrConnectionClosed),
    ],
    ids=["timeout", "no-responders", "conn-closed"],
)
async def test_request_translates_nats_error_to_sdk_sentinel(
    mock_nc: AsyncMock,
    make_msg: object,
    nats_err_cls: type[Exception],
    sdk_err_cls: type[Exception],
    assert_no_leaked_tasks: None,
) -> None:
    mock_nc.request.side_effect = nats_err_cls()
    pub = Publisher(mock_nc, max_payload=1024)
    with pytest.raises(sdk_err_cls):
        await pub.request("evt.test", make_msg(data=b"x"))  # type: ignore[operator]


# Publish-side error translation.
@pytest.mark.parametrize(
    ("nats_err_cls", "sdk_err_cls"),
    [
        (_NatsConnectionClosedError, ErrConnectionClosed),
        (_NatsOutboundBufferLimitError, ErrNotConnected),
    ],
    ids=["conn-closed", "outbound-buffer"],
)
async def test_publish_translates_nats_error_to_sdk_sentinel(
    mock_nc: AsyncMock,
    make_msg: object,
    nats_err_cls: type[Exception],
    sdk_err_cls: type[Exception],
    assert_no_leaked_tasks: None,
) -> None:
    mock_nc.publish.side_effect = nats_err_cls()
    pub = Publisher(mock_nc, max_payload=1024)
    with pytest.raises(sdk_err_cls):
        await pub.publish("evt.test", make_msg(data=b"x"))  # type: ignore[operator]


# Publish-side: any other exception → ErrPublishFailed.
async def test_publish_unknown_error_wraps_as_publish_failed(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    mock_nc.publish.side_effect = RuntimeError("kaboom")
    pub = Publisher(mock_nc, max_payload=1024)
    with pytest.raises(ErrPublishFailed):
        await pub.publish("evt.test", make_msg(data=b"x"))  # type: ignore[operator]


# §6.5 check 16: request honors deadline; default timeout is 30s.
async def test_request_default_timeout_passes_30_seconds(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    reply_msg = AsyncMock()
    mock_nc.request.return_value = reply_msg
    pub = Publisher(mock_nc, max_payload=1024)
    await pub.request("evt.test", make_msg(data=b"x"))  # type: ignore[operator]
    _args, kwargs = mock_nc.request.call_args
    assert kwargs["timeout"] == DEFAULT_REQUEST_TIMEOUT == 30.0


# request_with_timeout overrides default.
async def test_request_with_timeout_overrides_default(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    reply_msg = AsyncMock()
    mock_nc.request.return_value = reply_msg
    pub = Publisher(mock_nc, max_payload=1024)
    await pub.request_with_timeout(
        "evt.test", make_msg(data=b"x"), 0.5,  # type: ignore[operator]
    )
    _args, kwargs = mock_nc.request.call_args
    assert kwargs["timeout"] == 0.5


# §6.5 check 17: close idempotent; calls flush(5s).
async def test_close_idempotent_calls_flush_with_default_timeout(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    pub = Publisher(mock_nc, max_payload=1024)
    await pub.close()
    await pub.close()  # idempotent — second call is a no-op
    mock_nc.flush.assert_awaited_once_with(timeout=DEFAULT_FLUSH_TIMEOUT)


async def test_close_with_nc_none_is_safe(assert_no_leaked_tasks: None) -> None:
    pub = Publisher(None, max_payload=1024)
    await pub.close()  # must not raise


async def test_close_swallows_flush_error(
    mock_nc: AsyncMock, assert_no_leaked_tasks: None,
) -> None:
    mock_nc.flush.side_effect = RuntimeError("flush kaboom")
    pub = Publisher(mock_nc, max_payload=1024)
    await pub.close()  # logs WARN; no raise


# §6.5 check 18: use_middleware composes new mw as innermost
# (calls go A → B → handler for Use(A); Use(B)).
async def test_use_middleware_composes_new_as_innermost(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    call_order: list[str] = []

    def mw_a(nxt: object) -> object:
        async def _handler(ctx: object, m: object) -> None:
            call_order.append("A-pre")
            await nxt(ctx, m)  # type: ignore[operator]
            call_order.append("A-post")

        return _handler

    def mw_b(nxt: object) -> object:
        async def _handler(ctx: object, m: object) -> None:
            call_order.append("B-pre")
            await nxt(ctx, m)  # type: ignore[operator]
            call_order.append("B-post")

        return _handler

    pub = Publisher(mock_nc, max_payload=1024)
    pub.use_middleware(mw_a)  # type: ignore[arg-type]
    pub.use_middleware(mw_b)  # type: ignore[arg-type]
    await pub.publish("evt.test", make_msg(data=b"x"))  # type: ignore[operator]
    # Expect A wraps B which wraps terminal: A-pre, B-pre, terminal, B-post, A-post.
    assert call_order == ["A-pre", "B-pre", "B-post", "A-post"]


# §6.5 check 19: middleware on request runs as pre-send hook only.
async def test_request_middleware_runs_pre_send_only(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    reply_msg = AsyncMock()
    mock_nc.request.return_value = reply_msg
    pre_calls: list[str] = []

    def mw(nxt: object) -> object:
        async def _h(ctx: object, m: object) -> None:
            pre_calls.append("pre")
            await nxt(ctx, m)  # type: ignore[operator]
            # If middleware could wrap the response, we'd append "post" too —
            # but for request, this DOES run (since terminal is no-op). What
            # the check guarantees is we do NOT wrap the *reply*.
            pre_calls.append("post-noop")

        return _h

    pub = Publisher(mock_nc, max_payload=1024)
    pub.use_middleware(mw)  # type: ignore[arg-type]
    reply = await pub.request("evt.test", make_msg(data=b"x"))  # type: ignore[operator]
    assert reply is reply_msg  # nats-py's reply, untouched by middleware
    assert pre_calls == ["pre", "post-noop"]


# Middleware that raises short-circuits before the wire send (request side).
async def test_request_middleware_raise_short_circuits(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    def mw(nxt: object) -> object:
        async def _h(_ctx: object, _m: object) -> None:
            raise RuntimeError("mw-veto")

        return _h

    pub = Publisher(mock_nc, max_payload=1024)
    pub.use_middleware(mw)  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="mw-veto"):
        await pub.request("evt.test", make_msg(data=b"x"))  # type: ignore[operator]
    mock_nc.request.assert_not_called()


# max_payload property is stored but NOT enforced in publish (mirror Go).
async def test_max_payload_stored_but_not_enforced(
    mock_nc: AsyncMock, make_msg: object, assert_no_leaked_tasks: None,
) -> None:
    pub = Publisher(mock_nc, max_payload=8)  # tiny cap
    big = b"x" * 100  # 100 bytes >> 8-byte cap
    await pub.publish("evt.test", make_msg(data=big))  # type: ignore[operator]
    # Reached nats-py without pre-validation.
    mock_nc.publish.assert_awaited_once()
    # Property surfaces the configured value for caller introspection.
    assert pub.max_payload == 8

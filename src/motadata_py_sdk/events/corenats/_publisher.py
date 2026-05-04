"""Concrete ``Publisher`` over plain NATS (TPRD §6.2).

Wraps a caller-owned ``nats.aio.client.Client`` and implements the
``events.core.Publisher`` Protocol with publish + request semantics, error
translation to SDK sentinels, and a snapshot-then-invoke middleware chain.

Concurrency: see ``design/concurrency.md`` §events.corenats.Publisher —
``_closed`` + ``_middleware`` are guarded by a single ``asyncio.Lock`` held
only for the snapshot critical section; the I/O call runs unlocked. ``close``
is idempotent.

Mirror-Go MIRROR items honored:

* ``max_payload`` is stored but NOT pre-validated in ``publish`` — caller
  relies on NATS ``MaxPayloadError`` (TPRD §6.2 known-issue).
* ``request`` middleware runs as a pre-send hook only; cannot wrap the reply
  (TPRD §6.2 check 19).

[traces-to: TPRD-§6.2-Publisher]
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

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

from motadata_py_sdk.events.core import Context, NatsMsg
from motadata_py_sdk.events.corenats._const import (
    DEFAULT_FLUSH_TIMEOUT,
    DEFAULT_REQUEST_TIMEOUT,
)
from motadata_py_sdk.events.utils import (
    ErrConnectionClosed,
    ErrNoReply,
    ErrNotConnected,
    ErrPublishFailed,
    ErrRequestTimeout,
)

_LOG = logging.getLogger("motadata_py_sdk.events.corenats.publisher")

# Type aliases mirror api.py.stub §4.2.
PublishHandler = Callable[[Context, NatsMsg], Awaitable[None]]
"""[traces-to: TPRD-§6.2-PublishHandler]"""

PublishMiddleware = Callable[[PublishHandler], PublishHandler]
"""[traces-to: TPRD-§6.2-PublishMiddleware]"""


# Sentinel context placeholder. The TPRD models ``Context`` as a Protocol
# marker — concrete impl is just an opaque object. We expose ``_BG_CTX`` so
# callers (and ``BatchPublisher``) have something to pass through; it is
# semantically the Go ``context.Background()`` analog.
_BG_CTX: Context = object()  # Empty Protocol; any object satisfies it.


class Publisher:
    """Plain-NATS publisher.

    Wraps a caller-owned ``nats.aio.client.Client``; exposes ``publish`` /
    ``request`` / ``request_with_timeout`` / ``close``. Middleware chain is
    appended via ``use_middleware``; new middleware becomes the *innermost*
    of the existing chain (existing wrappers run first on the outbound path,
    composing as ``existing(mw(next))``). Snapshot-then-invoke under a single
    ``asyncio.Lock``.

    [traces-to: TPRD-§6.2-Publisher]
    [constraint: p50 <= 350us | bench/bench_corenats_publisher_publish_1kb]
    [constraint: allocs_per_op <= 12 | bench/bench_corenats_publisher_publish_1kb]
    """

    __slots__ = (
        "_closed",
        "_lock",
        "_max_payload",
        "_middleware",
        "_nc",
    )

    def __init__(self, nc: Any, max_payload: int) -> None:
        """Bind ``nc`` (caller-owned ``nats.aio.client.Client``).

        ``max_payload`` is stored but NOT enforced in ``publish`` (mirror Go;
        caller relies on the underlying NATS ``MaxPayloadError``). See
        ``scope.md`` Q-known-issues.

        [traces-to: TPRD-§6.2]
        """
        self._nc = nc
        self._max_payload = max_payload
        self._closed = False
        self._lock = asyncio.Lock()
        self._middleware: tuple[PublishMiddleware, ...] = ()

    @property
    def max_payload(self) -> int:
        """Configured ``max_payload`` value (stored, not enforced)."""
        return self._max_payload

    def use_middleware(self, mw: PublishMiddleware) -> None:
        """Append ``mw`` to the chain. ``mw`` becomes the innermost wrapper.

        Composes as ``existing(mw(next))`` — existing wrappers run first on
        the way out (TPRD §6.2 check 18). Not coroutine-safe-against-publish:
        call at startup before issuing publishes; or wrap with caller's lock.

        [traces-to: TPRD-§6.2-use-middleware]
        """
        # No lock around append: tuple swap is atomic vs reads (which snapshot
        # the tuple ref under the same _lock used by publish/request). Treat
        # use_middleware as a startup-time op; concurrent-with-publish is
        # explicitly NOT supported (mirror Go: same expectation).
        self._middleware = (*self._middleware, mw)

    async def publish(self, subject: str, msg: NatsMsg) -> None:
        """Publish ``msg`` to ``subject`` fire-and-forget.

        Sequence (mirror Go §6.2):

        1. Snapshot ``closed`` + middleware tuple under ``_lock``; release.
        2. If closed → raise :class:`ErrConnectionClosed`.
        3. If ``self._nc is None`` → raise :class:`ErrNotConnected`.
        4. Mutate ``msg.subject = subject`` (overwrites caller's value;
           verified by TPRD §6.5 check 13).
        5. Wrap inner handler with the snapshot chain (innermost first); run.
        6. On NATS error: classify → SDK sentinel; log; raise.

        OTel: scaffolds attrs for slice-9 wiring; this slice does NOT spawn
        the span (no tracer dependency yet) — just emits log records on
        error. Span attribute names reserved per TPRD §15.28
        (``messaging.system='nats'``, ``messaging.destination=<subject>``,
        ``messaging.operation='publish'``).

        Raises:
            ErrConnectionClosed: publisher ``close()`` already called.
            ErrNotConnected: underlying ``nc`` is ``None``.
            ErrPublishFailed: catch-all for nats-py errors not mapped to
                a more specific sentinel.

        [traces-to: TPRD-§6.2-publish]
        [traces-to: TPRD-§15.28]
        """
        async with self._lock:
            if self._closed:
                raise ErrConnectionClosed()  # str() == "connection closed"
            chain = self._middleware

        nc = self._nc
        if nc is None:
            # Zero-arg sentinel — byte-exact `.args[0]=="not connected"` per
            # TPRD §4.6 wire contract; cross-language str() equality.
            raise ErrNotConnected()

        async def _terminal(_ctx: Context, m: NatsMsg) -> None:
            # Mutate subject mirror-Go (TPRD §6.5 check 13).
            m.subject = subject
            try:
                await nc.publish(
                    subject,
                    m.data,
                    reply=m.reply,
                    headers=m.headers,
                )
            except _NatsConnectionClosedError as exc:
                # Diagnostic detail goes to logs + __cause__; .args[0] stays
                # byte-exact "connection closed" per TPRD §4.6.
                _LOG.warning(
                    "nats publish: connection closed",
                    extra={
                        "subject": subject,
                        "exc_type": type(exc).__name__,
                    },
                )
                raise ErrConnectionClosed() from exc
            except _NatsOutboundBufferLimitError as exc:
                # Outbound-buffer overflow surfaces as ErrNotConnected per
                # the nats-py classification table; preserve byte-exact
                # "not connected" sentinel string.
                _LOG.warning(
                    "nats publish: outbound buffer limit reached",
                    extra={
                        "subject": subject,
                        "exc_type": type(exc).__name__,
                    },
                )
                raise ErrNotConnected() from exc
            except Exception as exc:
                _LOG.error(
                    "nats publish failed",
                    extra={
                        "subject": subject,
                        "exc_type": type(exc).__name__,
                        "err": str(exc),
                    },
                )
                # Byte-exact "publish failed"; full detail in __cause__.
                raise ErrPublishFailed() from exc

        handler: PublishHandler = _terminal
        # Wrap innermost-first so outermost (chain[0]) runs first on the way out.
        for mw in reversed(chain):
            handler = mw(handler)
        await handler(_BG_CTX, msg)

    async def request(self, subject: str, msg: NatsMsg) -> NatsMsg:
        """Send ``msg`` to ``subject`` and await a reply.

        Middleware on ``request`` runs as a *pre-send hook only* — wraps a
        no-op terminal handler. Cannot wrap the response (mirror Go;
        TPRD §6.2 check 19). Errors from middleware short-circuit before the
        request goes on the wire.

        Default timeout: :data:`DEFAULT_REQUEST_TIMEOUT` (30s) when caller
        passes no deadline. ``request_with_timeout`` overrides explicitly.

        Error translation:

        * ``nats.errors.TimeoutError`` → :class:`ErrRequestTimeout`
        * ``nats.errors.NoRespondersError`` → :class:`ErrNoReply`
        * ``nats.errors.ConnectionClosedError`` → :class:`ErrConnectionClosed`

        [traces-to: TPRD-§6.2-request]
        """
        return await self._request_impl(subject, msg, DEFAULT_REQUEST_TIMEOUT)

    async def request_with_timeout(
        self, subject: str, msg: NatsMsg, timeout: float,  # noqa: ASYNC109
    ) -> NatsMsg:
        """Thin wrapper with explicit timeout (TPRD §6.2-request-with-timeout).

        ``timeout`` is in seconds. Passes through to :meth:`request` semantics
        with the caller-supplied bound rather than :data:`DEFAULT_REQUEST_TIMEOUT`.

        [traces-to: TPRD-§6.2-request-with-timeout]
        """
        return await self._request_impl(subject, msg, timeout)

    async def _request_impl(
        self, subject: str, msg: NatsMsg, timeout: float,  # noqa: ASYNC109
    ) -> NatsMsg:
        async with self._lock:
            if self._closed:
                raise ErrConnectionClosed()  # str() == "connection closed"
            chain = self._middleware

        nc = self._nc
        if nc is None:
            # Zero-arg byte-exact sentinel per TPRD §4.6.
            raise ErrNotConnected()

        # Mirror Go check 19: middleware on request runs as pre-send hook only.
        # Terminal is a no-op; if any mw raises, request is short-circuited.
        async def _noop(_ctx: Context, _m: NatsMsg) -> None:
            return None

        msg.subject = subject
        pre_send: PublishHandler = _noop
        for mw in reversed(chain):
            pre_send = mw(pre_send)
        await pre_send(_BG_CTX, msg)

        try:
            reply = await nc.request(
                subject,
                msg.data,
                timeout=timeout,
                headers=msg.headers,
            )
        except _NatsTimeoutError as exc:
            _LOG.warning(
                "nats request timed out",
                extra={
                    "subject": subject,
                    "timeout_s": timeout,
                    "exc_type": type(exc).__name__,
                },
            )
            # Byte-exact "request timeout"; timeout value preserved in log+__cause__.
            raise ErrRequestTimeout() from exc
        except _NatsNoRespondersError as exc:
            _LOG.warning(
                "nats request: no responders",
                extra={
                    "subject": subject,
                    "exc_type": type(exc).__name__,
                },
            )
            # Byte-exact "no reply received".
            raise ErrNoReply() from exc
        except _NatsConnectionClosedError as exc:
            _LOG.warning(
                "nats request: connection closed",
                extra={
                    "subject": subject,
                    "exc_type": type(exc).__name__,
                },
            )
            # Byte-exact "connection closed".
            raise ErrConnectionClosed() from exc
        except Exception as exc:
            _LOG.error(
                "nats request failed",
                extra={
                    "subject": subject,
                    "exc_type": type(exc).__name__,
                    "err": str(exc),
                },
            )
            # Byte-exact "publish failed"; specific failure preserved in __cause__.
            raise ErrPublishFailed() from exc
        # nats-py returns nats.aio.msg.Msg (typed as Any from the stub-less
        # third-party module per pyproject mypy override); structurally
        # satisfies NatsMsg Protocol.
        return reply  # type: ignore[no-any-return]

    async def close(self) -> None:
        """Close the publisher; idempotent.

        Acquires the lock; flips ``_closed``; calls ``nc.flush(timeout)`` with
        :data:`DEFAULT_FLUSH_TIMEOUT` (5s). Second call returns ``None`` with
        no side effect (TPRD §6.2 check 17).

        [traces-to: TPRD-§6.2-close]
        """
        async with self._lock:
            if self._closed:
                return
            self._closed = True
            nc = self._nc

        if nc is None:
            return
        try:
            await nc.flush(timeout=DEFAULT_FLUSH_TIMEOUT)
        except Exception as exc:
            # Flush errors on close are logged, not raised — mirrors Go's
            # close-best-effort semantic.
            _LOG.warning(
                "nats flush on publisher close failed",
                extra={"err": str(exc)},
            )


# Compile-time Protocol conformance check (CLAUDE.md §6: interface-first
# for testability). Equivalent to Go's `var _ Interface = (*Impl)(nil)`.
# Type-checked under `TYPE_CHECKING` so it costs nothing at runtime; mypy
# --strict still sees it.
if TYPE_CHECKING:
    from motadata_py_sdk.events.core import Publisher as _PublisherProto

    def _assert_protocol() -> _PublisherProto:
        return Publisher(nc=None, max_payload=0)

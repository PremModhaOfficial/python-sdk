"""Concrete ``Subscriber`` over plain NATS (TPRD §6.4).

Wraps a caller-owned ``nats.aio.client.Client``; exposes ``subscribe`` /
``queue_subscribe`` / ``unsubscribe`` / ``close``. Implements the
``events.core.Subscriber`` Protocol.

Mirror-Go MIRROR items honored:

* ``unsubscribe(sub)`` is named "unsubscribe" but ACTUALLY CALLS
  ``sub.drain()`` (TPRD §6.5 check 34).
* ``close()`` returns ``None`` even when individual drains fail (errors
  logged at WARN with ``error_count``; TPRD §6.5 check 33).

DD-1 invariant (`design/concurrency.md`): if an ``on_error`` hook is
registered, each per-sub drain error during ``close()`` is passed to
``await self._on_error(exc)`` BEFORE the WARN log. Hook errors are
swallowed via ``log.exception`` to avoid close-time recursion. Default
``on_error=None`` preserves Go-equivalent silent behavior.

[traces-to: TPRD-§6.4-Subscriber]
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from motadata_py_sdk.events.core import (
    Context,
    MessageHandler,
    Subscription,
)
from motadata_py_sdk.events.utils import (
    ErrConnectionClosed,
    ErrNotConnected,
)

_LOG = logging.getLogger("motadata_py_sdk.events.corenats.subscriber")

# Type aliases mirror api.py.stub §4.4.
SubscribeHandler = MessageHandler
"""[traces-to: TPRD-§6.4-SubscribeHandler]"""

SubscribeMiddleware = Callable[[SubscribeHandler], SubscribeHandler]
"""[traces-to: TPRD-§6.4-SubscribeMiddleware]"""

# Reuse the Publisher background-context sentinel.
_BG_CTX: Context = object()  # Empty Protocol; any object satisfies it.


class _Subscription:
    """Internal Subscription impl wrapping nats-py's ``Subscription``.

    Exposes the ``events.core.Subscription`` Protocol surface
    (``subject() / unsubscribe() / drain() / is_valid()``) and carries the
    per-sub cancel ``asyncio.Event`` checked at the top of the NATS callback.

    [traces-to: TPRD-§6.4-Subscription-impl]
    """

    __slots__ = ("_cancel", "_drained", "_nats_sub", "_subject")

    def __init__(self, nats_sub: Any, subject: str, cancel: asyncio.Event) -> None:
        self._nats_sub = nats_sub
        self._subject = subject
        self._cancel = cancel
        self._drained = False

    def subject(self) -> str:
        """Return the subscribed subject (may include wildcards)."""
        return self._subject

    async def unsubscribe(self) -> None:
        """Mirror Go: ACTUALLY calls ``sub.drain()`` (TPRD §6.5 check 34)."""
        await self.drain()

    async def drain(self) -> None:
        """Graceful: stop new deliveries, finish in-flight."""
        if self._drained:
            return
        self._drained = True
        self._cancel.set()
        try:
            await self._nats_sub.drain()
        except BaseException:
            # Re-raise; the caller (Subscriber.close) is responsible for
            # collecting + logging.
            raise

    def is_valid(self) -> bool:
        """``True`` until the subscription is unsubscribed or drained."""
        return not self._drained


# Type alias for the optional async error hook.
_OnErrorHook = Callable[[BaseException], Awaitable[None]] | None


class Subscriber:
    """Plain-NATS subscriber (callback-based).

    Wraps a caller-owned ``nats.aio.client.Client``. Subscribe registers an
    asyncio callback with nats-py; nats-py invokes it via
    ``asyncio.create_task`` per delivered message. The Subscriber itself
    does NOT spawn tasks.

    [traces-to: TPRD-§6.4-Subscriber]
    [constraint: p50_callback_dispatch <= 25us | bench/bench_corenats_subscriber_dispatch]
    """

    __slots__ = (
        "_closed",
        "_lock",
        "_middleware",
        "_nc",
        "_on_error",
        "_subs",
    )

    def __init__(
        self,
        nc: Any,
        *,
        on_error: _OnErrorHook = None,
    ) -> None:
        """Bind ``nc`` (caller-owned ``nats.aio.client.Client``).

        Args:
            nc: caller-owned ``nats.aio.client.Client``.
            on_error: optional async callback invoked on the close path
                whenever a per-sub drain error is caught. Default ``None``
                preserves Go-equivalent silent behavior (errors logged at
                WARN; never propagated to the caller).

                The hook fires BEFORE the WARN log entry (DD-1 invariant).
                It MUST NOT raise — if it does, the exception is swallowed
                with a single ``log.exception`` (avoids close-time
                recursion); processing continues.

        [traces-to: TPRD-§6.4]
        """
        self._nc = nc
        self._closed = False
        self._lock = asyncio.Lock()
        self._middleware: tuple[SubscribeMiddleware, ...] = ()
        # Keyed by id(nats_sub) — O(1) lookup; mirrors Go's pointer-keyed map.
        self._subs: dict[int, _Subscription] = {}
        self._on_error: _OnErrorHook = on_error

    def use_middleware(self, mw: SubscribeMiddleware) -> None:
        """Append ``mw``; same chain semantics as
        :meth:`Publisher.use_middleware`.

        [traces-to: TPRD-§6.4-use-middleware]
        """
        self._middleware = (*self._middleware, mw)

    def set_error_handler(self, cb: _OnErrorHook) -> None:
        """Replace or clear the ``on_error`` hook post-construction.

        Pass ``None`` to revert to Go-default silent behavior. Single-task
        safe (asyncio cooperative scheduling); not thread-safe.

        [traces-to: TPRD-§6.4-set-error-handler]
        """
        self._on_error = cb

    async def _check_ready(self) -> None:
        async with self._lock:
            if self._closed:
                # Zero-arg sentinel; byte-exact `.args[0]=="connection closed"`
                # per TPRD §4.6 wire-contract.
                raise ErrConnectionClosed()
        if self._nc is None:
            # Byte-exact "not connected" per TPRD §4.6.
            raise ErrNotConnected()
        # nats-py exposes `.is_connected`; if absent (e.g., bare AsyncMock),
        # we tolerate it as connected.
        is_connected = getattr(self._nc, "is_connected", True)
        if not is_connected:
            # Byte-exact "not connected"; reason recorded in subscribe-call log.
            raise ErrNotConnected()

    def _snapshot_chain(self) -> tuple[SubscribeMiddleware, ...]:
        # Atomic tuple read; no lock needed (treated as startup-time op).
        return self._middleware

    async def subscribe(
        self, subject: str, handler: SubscribeHandler,
    ) -> Subscription:
        """Subscribe ``handler`` to ``subject`` (may include wildcards).

        Per TPRD §6.4 (algorithms.md A8):

        1. ``check_ready``: closed → :class:`ErrConnectionClosed`;
           ``nc`` disconnected → :class:`ErrNotConnected`.
        2. Build per-sub cancel ``asyncio.Event``.
        3. Snapshot middleware chain; wrap ``handler``
           (innermost-first composition).
        4. Build NATS callback: drop early if cancel fired; else invoke
           wrapped handler. Handler errors are CAUGHT and NOT propagated
           to NATS (no NAK in core NATS).
        5. ``await nc.subscribe(subject, cb=cb)``; store in
           ``_subs[id(nats_sub)]``; INFO log "NATS subscription created".

        Span attrs reserved for slice-9 OTel wiring per TPRD §15.28:
        ``messaging.system='nats'``, ``messaging.destination=<subject>``,
        ``messaging.operation='subscribe'`` (or ``receive`` for the inner
        per-msg span).

        [traces-to: TPRD-§6.4-subscribe]
        [traces-to: TPRD-§15.28]
        """
        return await self._subscribe_impl(subject, queue=None, handler=handler)

    async def queue_subscribe(
        self, subject: str, queue: str, handler: SubscribeHandler,
    ) -> Subscription:
        """Same as :meth:`subscribe` with NATS queue group ``queue``.

        Span name 'nats.queue_subscribe'; +``messaging.queue=<queue>`` attr
        (TPRD §15.28). Load is distributed across queue-group members
        (TPRD §6.5 check 37).

        [traces-to: TPRD-§6.4-queue-subscribe]
        """
        return await self._subscribe_impl(
            subject, queue=queue, handler=handler,
        )

    async def _subscribe_impl(
        self,
        subject: str,
        queue: str | None,
        handler: SubscribeHandler,
    ) -> Subscription:
        await self._check_ready()
        cancel = asyncio.Event()
        chain = self._snapshot_chain()

        wrapped: SubscribeHandler = handler
        for mw in reversed(chain):
            wrapped = mw(wrapped)

        async def _cb(msg: Any) -> None:
            # Per algorithms.md A8: drop early if cancel fired.
            if cancel.is_set():
                return
            try:
                await wrapped(_BG_CTX, msg)
            except BaseException as exc:
                # Handler errors are NOT propagated to NATS (no NAK in
                # core NATS — fire-and-forget). Log + swallow.
                _LOG.warning(
                    "subscribe handler raised",
                    extra={"subject": subject, "err": str(exc)},
                )

        nc = self._nc
        try:
            if queue is not None:
                nats_sub = await nc.subscribe(subject, queue=queue, cb=_cb)
            else:
                nats_sub = await nc.subscribe(subject, cb=_cb)
        except Exception as exc:
            cancel.set()
            _LOG.error(
                "nats subscribe failed",
                extra={"subject": subject, "err": str(exc)},
            )
            raise

        sub = _Subscription(nats_sub, subject, cancel)
        async with self._lock:
            self._subs[id(nats_sub)] = sub
        _LOG.info(
            "NATS subscription created",
            extra={"subject": subject, "queue": queue or ""},
        )
        return sub

    async def unsubscribe(self, sub: Subscription) -> None:
        """Mirror Go quirk: named ``unsubscribe``, ACTUALLY calls
        ``sub.drain()`` (TPRD §6.5 check 34).

        Type-check: only acts on internal ``_Subscription`` instances; any
        other object → silent no-op (TPRD §6.5 check 35).

        [traces-to: TPRD-§6.4-unsubscribe]
        """
        if not isinstance(sub, _Subscription):
            return
        async with self._lock:
            removed = self._subs.pop(id(sub._nats_sub), None)
        if removed is None:
            return
        await removed.drain()

    async def close(self) -> None:
        """Close all subscriptions; idempotent; never raises.

        Per TPRD §6.4 + DD-1:

        1. Hold the write lock for the entire close (mirrors Go).
        2. Flip ``_closed=True``.
        3. For each registered sub: cancel its token, ``await sub.drain()``.
           Collect errors into ``errs``.
        4. For each error: if ``self._on_error`` is set, ``await self._on_error(err)``
           BEFORE the WARN log (DD-1). Hook exceptions are swallowed via
           ``log.exception`` (avoids close-time recursion).
        5. If ``len(errs) > 0``: WARN
           "errors draining subscriptions during close" with ``error_count``.
        6. Clear ``_subs``. INFO "NATS subscriber closed" with
           ``subscriptions_closed``. Return ``None`` unconditionally.

        [traces-to: TPRD-§6.4-close]
        """
        async with self._lock:
            if self._closed:
                return
            self._closed = True
            subs = list(self._subs.values())
            self._subs.clear()

            errs: list[BaseException] = []
            for sub in subs:
                sub._cancel.set()
                try:
                    await sub.drain()
                except BaseException as exc:
                    errs.append(exc)

            # DD-1 invariant: hook fires BEFORE the WARN log.
            if self._on_error is not None and errs:
                hook = self._on_error
                for err in errs:
                    try:
                        await hook(err)
                    except BaseException:
                        _LOG.exception(
                            "subscriber on_error hook raised",
                        )

            if errs:
                _LOG.warning(
                    "errors draining subscriptions during close",
                    extra={"error_count": len(errs)},
                )

            _LOG.info(
                "NATS subscriber closed",
                extra={"subscriptions_closed": len(subs)},
            )
        return None


# Compile-time Protocol conformance check (CLAUDE.md §6) — TYPE_CHECKING
# only, zero runtime cost.
if TYPE_CHECKING:
    from motadata_py_sdk.events.core import (
        Subscriber as _SubscriberProto,
    )
    from motadata_py_sdk.events.core import (
        Subscription as _SubscriptionProto,
    )

    def _assert_subscriber_protocol() -> _SubscriberProto:
        return Subscriber(nc=None)

    def _assert_subscription_protocol() -> _SubscriptionProto:
        return _Subscription(
            nats_sub=None, subject="", cancel=asyncio.Event(),
        )

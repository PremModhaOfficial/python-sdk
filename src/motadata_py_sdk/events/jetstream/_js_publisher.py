"""``JsPublisher`` (TPRD §7.2) — JetStream publisher with PubAck.

Carved out as JsPublisher-specific Protocol (per design DD-2 NOTE): unlike
core :class:`motadata_py_sdk.events.corenats.Publisher` (returns ``None``),
JsPublisher.publish returns a :class:`PubAck`. ``publish_async`` returns an
``asyncio.Future[PubAck]``.

Mirror Go (TPRD §7.2 known-issues):

* ``publish_async`` skips pre-validation (mirror Go gap; documented in
  ``scope.md``).
* ``publish_async`` has NO caller-side concurrency limit — unbounded spawned
  tasks. The ``asyncio_tasks`` drift signal (perf-budget §F) is the safety
  net; rate-limiting belongs in middleware.
* ``max_payload`` IS enforced in ``publish`` (unlike core Publisher which
  stores-but-not-enforces) — TPRD §7.2 explicitly mandates the
  ``ErrMessageTooLarge`` translation here.

OTel scaffolding (TPRD §15.28): publish + publish_async emit span name
:data:`SPAN_JETSTREAM_PUBLISH` with attrs ``messaging.system='nats'``,
``messaging.destination=<subject>``, ``messaging.operation='publish'``.
Slice 9 wires the live tracer; this slice records the attrs as log fields
so downstream conformance tests can assert on shape.

[traces-to: TPRD-§7.2-Publisher]
[traces-to: TPRD-§15.28]
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from motadata_py_sdk.events.core import Context, NatsMsg
from motadata_py_sdk.events.corenats._publisher import (
    PublishHandler,
    PublishMiddleware,
)
from motadata_py_sdk.events.jetstream._const import (
    ATTR_MESSAGING_DESTINATION,
    ATTR_MESSAGING_OPERATION,
    ATTR_MESSAGING_SYSTEM,
    DEFAULT_FLUSH_TIMEOUT,
    SPAN_JETSTREAM_PUBLISH,
)
from motadata_py_sdk.events.utils import (
    ErrConnectionClosed,
    ErrInvalidMessage,
    ErrInvalidSubject,
    ErrJetStreamNotEnabled,
    ErrMessageTooLarge,
    ErrPublishFailed,
)

_LOG = logging.getLogger("motadata_py_sdk.events.jetstream.publisher")

# Sentinel context placeholder mirrors corenats Publisher's _BG_CTX.
_BG_CTX: Context = object()


@dataclass(frozen=True, slots=True)
class PubAck:
    """JetStream publish ack.

    [traces-to: TPRD-§7.2-PubAck]
    """

    stream: str
    sequence: int
    domain: str = ""


# Internal handler shape: returns the PubAck (NOT None like corenats).
_JsPublishHandler = Callable[[Context, NatsMsg], Awaitable[PubAck]]


class JsPublisher:
    """JetStream publisher with sync + async publish (TPRD §7.2).

    Wraps a caller-owned ``nats.aio.client.Client`` (``nc``) plus a
    ``nats.js.JetStreamContext`` (``js``). Both are caller-owned per TPRD
    §2 invariant 1; this class never opens or closes the connection.

    [traces-to: TPRD-§7.2-Publisher]
    [constraint: p50 <= 1500us | bench/bench_jetstream_publisher_publish_1kb]
    [constraint: p50_async <= 30us | bench/bench_jetstream_publisher_publish_async_1kb]
    """

    __slots__ = (
        "_closed",
        "_js",
        "_lock",
        "_max_payload",
        "_middleware",
        "_nc",
    )

    def __init__(self, nc: Any, js: Any, max_payload: int) -> None:
        """Bind ``nc`` (NATS client) + ``js`` (JetStream context).

        ``max_payload`` IS enforced in :meth:`publish` per TPRD §7.2 (unlike
        the core Publisher which stores-but-not-enforces). 0 disables the
        check.

        [traces-to: TPRD-§7.2-Publisher-init]
        """
        self._nc = nc
        self._js = js
        self._max_payload = max_payload
        self._closed = False
        self._lock = asyncio.Lock()
        self._middleware: tuple[PublishMiddleware, ...] = ()

    @property
    def max_payload(self) -> int:
        """Configured max payload (bytes); ``0`` disables enforcement."""
        return self._max_payload

    def use_middleware(self, mw: PublishMiddleware) -> None:
        """Append ``mw`` to the chain (innermost-first composition).

        Same contract as :meth:`corenats.Publisher.use_middleware`: outer
        wrappers run first on the way out (TPRD §6.2 check 18). Treat as a
        startup-time op; concurrent-with-publish is not supported.

        [traces-to: TPRD-§7.2-use-middleware]
        """
        self._middleware = (*self._middleware, mw)

    async def publish(self, subject: str, msg: NatsMsg) -> PubAck:
        """Publish ``msg`` to ``subject`` with synchronous PubAck (TPRD §7.2).

        Sequence:

        1. Snapshot ``closed`` + middleware tuple under ``_lock``; release.
        2. If closed → :class:`ErrConnectionClosed`.
        3. ``subject == ""`` → :class:`ErrInvalidSubject`.
        4. ``msg is None`` → :class:`ErrInvalidMessage`.
        5. ``self._js is None`` → :class:`ErrJetStreamNotEnabled`.
        6. ``max_payload > 0 and len(msg.data) > max_payload`` →
           :class:`ErrMessageTooLarge` (raised raw zero-arg per
           slice-4-byte-exact-contract; underlying detail goes to log +
           ``__cause__``).
        7. Mutate ``msg.subject = subject`` (mirror Go).
        8. Run wrapped chain → ``js.publish_msg(...)``; build :class:`PubAck`.

        OTel: scaffolds span :data:`SPAN_JETSTREAM_PUBLISH` with attrs
        ``messaging.system='nats'``, ``messaging.destination=<subject>``,
        ``messaging.operation='publish'`` (TPRD §15.28). Slice 9 wires the
        tracer; this slice emits them as log fields.

        [traces-to: TPRD-§7.2-publish]
        [traces-to: TPRD-§15.28]
        """
        async with self._lock:
            if self._closed:
                raise ErrConnectionClosed()
            chain = self._middleware

        if subject == "":
            raise ErrInvalidSubject()
        if msg is None:
            raise ErrInvalidMessage()
        js = self._js
        if js is None:
            raise ErrJetStreamNotEnabled()
        if self._max_payload > 0 and len(msg.data) > self._max_payload:
            # Byte-exact zero-arg sentinel (per slice-4 lesson). Diagnostic
            # detail in __cause__ + the log line below.
            _LOG.warning(
                "jetstream publish: payload exceeds max_payload",
                extra={
                    "subject": subject,
                    "size_bytes": len(msg.data),
                    "limit_bytes": self._max_payload,
                },
            )
            raise ErrMessageTooLarge()

        async def _terminal(_ctx: Context, m: NatsMsg) -> PubAck:
            m.subject = subject
            # OTel scaffold (slice-9 will emit the actual span).
            _LOG.debug(
                "jetstream publish span",
                extra={
                    "span_name": SPAN_JETSTREAM_PUBLISH,
                    ATTR_MESSAGING_SYSTEM: "nats",
                    ATTR_MESSAGING_DESTINATION: subject,
                    ATTR_MESSAGING_OPERATION: "publish",
                },
            )
            try:
                # nats-py JetStreamContext.publish signature:
                #   publish(subject, payload, *, headers=None, ...)
                # Returns nats.js.api.PubAck-shaped object with
                # `.stream`, `.seq`, `.domain` attrs.
                kwargs: dict[str, Any] = {}
                if m.headers is not None:
                    kwargs["headers"] = m.headers
                ack = await js.publish(subject, m.data, **kwargs)
            except Exception as exc:
                _LOG.error(
                    "jetstream publish failed",
                    extra={
                        "subject": subject,
                        "exc_type": type(exc).__name__,
                        "err": str(exc),
                    },
                )
                # Byte-exact "publish failed"; full detail in __cause__.
                raise ErrPublishFailed() from exc
            stream = getattr(ack, "stream", "")
            sequence = int(getattr(ack, "seq", 0))
            domain = getattr(ack, "domain", "") or ""
            return PubAck(stream=stream, sequence=sequence, domain=domain)

        handler: _JsPublishHandler = _terminal
        for mw in reversed(chain):
            # Middleware is typed against corenats PublishHandler (None
            # return); the cast is safe because mw never inspects the
            # awaited value — it just chains the call.
            handler = _adapt_middleware(mw, handler)
        return await handler(_BG_CTX, msg)

    def publish_async(
        self, subject: str, msg: NatsMsg,
    ) -> "asyncio.Future[PubAck]":
        """Publish ``msg`` async; return a future resolved with PubAck.

        Mirror Go (TPRD §7.2):

        * NO pre-validation of ``subject`` / ``msg`` / payload size — the
          inner JetStream layer reports the failure; the future surfaces it.
        * NO caller-side concurrency limit — each call spawns one task.

        Closed → set :class:`ErrConnectionClosed` on the future BEFORE
        returning. ``js is None`` → set :class:`ErrJetStreamNotEnabled`.
        Inner errors → ERROR log "async JetStream publish failed" + set
        exception on the future.

        [traces-to: TPRD-§7.2-publish-async]
        [traces-to: TPRD-§15.28]
        """
        loop = asyncio.get_event_loop()
        fut: asyncio.Future[PubAck] = loop.create_future()
        # Closed snapshot is best-effort (no lock — design Q-known-issues
        # explicitly accepts this for the async path).
        if self._closed:
            fut.set_exception(ErrConnectionClosed())
            return fut

        chain = self._middleware
        js = self._js
        nc = self._nc  # noqa: F841 — kept for span parity with publish()

        async def _runner() -> None:
            if js is None:
                fut.set_exception(ErrJetStreamNotEnabled())
                return

            async def _terminal(_ctx: Context, m: NatsMsg) -> PubAck:
                m.subject = subject
                _LOG.debug(
                    "jetstream publish_async span",
                    extra={
                        "span_name": SPAN_JETSTREAM_PUBLISH,
                        ATTR_MESSAGING_SYSTEM: "nats",
                        ATTR_MESSAGING_DESTINATION: subject,
                        ATTR_MESSAGING_OPERATION: "publish",
                    },
                )
                kwargs: dict[str, Any] = {}
                if m.headers is not None:
                    kwargs["headers"] = m.headers
                ack = await js.publish(subject, m.data, **kwargs)
                stream = getattr(ack, "stream", "")
                sequence = int(getattr(ack, "seq", 0))
                domain = getattr(ack, "domain", "") or ""
                return PubAck(stream=stream, sequence=sequence, domain=domain)

            handler: _JsPublishHandler = _terminal
            for mw in reversed(chain):
                handler = _adapt_middleware(mw, handler)

            try:
                ack = await handler(_BG_CTX, msg)
            except Exception as exc:
                _LOG.error(
                    "async JetStream publish failed",
                    extra={
                        "subject": subject,
                        "exc_type": type(exc).__name__,
                        "err": str(exc),
                    },
                )
                if not fut.done():
                    fut.set_exception(exc)
                return
            if not fut.done():
                fut.set_result(ack)

        # Spawn the worker task. We attach a no-op done callback so the
        # GC keeps the task alive across the await; the future itself is
        # returned to the caller for them to await.
        task = loop.create_task(_runner())
        # Avoid "Task was destroyed but it is pending!" warnings if the
        # caller drops the future without awaiting — the task still runs.
        fut.add_done_callback(lambda _f: None)
        # Keep task reference attached to the future so neither GCs early.
        fut._js_publish_task = task  # type: ignore[attr-defined]
        return fut

    async def close(self) -> None:
        """Idempotent close; flushes underlying nc with ``DEFAULT_FLUSH_TIMEOUT``.

        Errors during flush are logged at WARN; close never raises.

        [traces-to: TPRD-§7.2-close]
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
            _LOG.warning(
                "nats flush on JsPublisher close failed",
                extra={"err": str(exc)},
            )


def _adapt_middleware(
    mw: PublishMiddleware,
    inner: _JsPublishHandler,
) -> _JsPublishHandler:
    """Wrap a corenats PublishMiddleware so it composes over a PubAck-returning
    inner handler.

    Middleware are typed ``Callable[[PublishHandler], PublishHandler]`` —
    they NEVER inspect the awaited value, only chain the call. We adapt by
    wrapping ``inner`` with a thin shim that satisfies the corenats
    ``PublishHandler`` contract (``-> None``) while smuggling the PubAck
    out via a closure cell.
    """
    cell: list[PubAck] = []
    err_cell: list[BaseException] = []

    async def _shim(ctx: Context, m: NatsMsg) -> None:
        try:
            cell.append(await inner(ctx, m))
        except BaseException as exc:  # noqa: BLE001 — we re-raise after capture
            err_cell.append(exc)
            raise

    wrapped: PublishHandler = mw(_shim)

    async def _adapter(ctx: Context, m: NatsMsg) -> PubAck:
        cell.clear()
        err_cell.clear()
        try:
            await wrapped(ctx, m)
        except BaseException:
            if err_cell:
                # Re-raise inner; middleware passed it through.
                raise err_cell[0]
            raise
        # If middleware swallowed the inner error without raising, surface
        # ErrPublishFailed so the caller sees a typed sentinel.
        if not cell:
            raise ErrPublishFailed()
        return cell[0]

    return _adapter


# Compile-time interface assertion (informational; JsPublisher is its own
# Protocol per design DD-2).
if TYPE_CHECKING:
    pass


__all__ = ["JsPublisher", "PubAck"]

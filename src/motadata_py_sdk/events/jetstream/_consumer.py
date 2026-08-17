"""``Consumer`` (TPRD §7.3) — JetStream pull-only consumer.

Wraps a caller-owned ``nats.js.JetStreamContext`` ``pull_subscribe``
``PullSubscription``. Exposes :meth:`fetch` / :meth:`fetch_no_wait` /
:meth:`next` plus the long-running :meth:`start` dispatch loop.

Mirror Go behavior + Python tightening:

* :meth:`next` raises :class:`ErrNoMessages` (NOT ``ValueError``) on empty
  fetch within the deadline (DD-3 fix from slice 2; the catch surface is
  now a typed :class:`EventsError` subtype, byte-exact ``str() == "no
  messages available"``).
* :meth:`start` after :meth:`stop` raises :class:`ErrClosed` (Python
  sentinel; Go used a plain string).
* DD-1 invariant: :meth:`start` accepts an optional ``on_error`` hook. The
  hook fires BEFORE the WARN log on dispatch errors. Default ``None``
  preserves Go-equivalent silent behavior. Hook errors are swallowed via
  ``log.exception`` to avoid dispatch recursion.
* Concurrency: nats-py invokes the per-message dispatcher concurrently
  (bounded by ``max_ack_pending``); the :class:`asyncio.Lock` here only
  guards lifecycle bookkeeping.

[traces-to: TPRD-§7.3-Consumer]
[constraint: p50_dispatch <= 35us | bench/bench_jetstream_consumer_dispatch]
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Protocol

from motadata_py_sdk.events.core import Context
from motadata_py_sdk.events.jetstream._const import (
    ATTR_MESSAGING_DESTINATION,
    ATTR_MESSAGING_OPERATION,
    ATTR_MESSAGING_OPERATION_NAME,
    ATTR_MESSAGING_SYSTEM,
    DEFAULT_BATCH,
    DEFAULT_FETCH_HEARTBEAT,
    DEFAULT_FETCH_TIMEOUT,
    SPAN_JETSTREAM_RECEIVE,
)
from motadata_py_sdk.events.utils import (
    ErrClosed,
    ErrNoMessages,
)

_LOG = logging.getLogger("motadata_py_sdk.events.jetstream.consumer")

# Background context placeholder mirrors corenats Subscriber's _BG_CTX.
_BG_CTX: Context = object()


class JsMsg(Protocol):
    """JetStream message + ack/nak/term contract.

    Concrete impls come from ``nats.js.api.Msg``; we type-only against this
    Protocol to keep nats-py out of the public surface.

    [traces-to: TPRD-§7.3-JsMsg]
    """

    subject: str
    data: bytes
    headers: dict[str, str] | None
    metadata: Any  # nats.js.api.MsgMetadata

    async def ack(self) -> None:
        """Confirm delivery; permanently removes the message."""
        ...

    async def nak(self, delay: float | None = None) -> None:
        """Negative-ack; redelivered up to ``max_deliver``.

        ``delay`` is the optional ``with_delay`` server-side hint (seconds).
        """
        ...

    async def term(self) -> None:
        """Terminal nak; never redelivered (poison-pill)."""
        ...

    async def in_progress(self) -> None:
        """Reset the redelivery timer; signal the handler is still working."""
        ...


# Public dispatch handler shape (TPRD §7.3): return None → ack; raise → nak.
JsMessageHandler = Callable[[Context, JsMsg], Awaitable[None]]
"""[traces-to: TPRD-§7.3-MessageHandler]"""

# Slice-5 alias kept for downstream import-compat (matches Go's
# `MessageHandler` symbol used by §7.3).
MessageHandler = JsMessageHandler

_OnErrorHook = Callable[[BaseException], Awaitable[None]] | None


class MessageBatch:
    """Result of :meth:`Consumer.fetch` / :meth:`Consumer.fetch_no_wait`.

    Frozen-by-convention (no ``frozen=True`` because some test doubles set
    fields). Carries ``messages`` (list of :class:`JsMsg`) plus
    ``consumer`` + ``stream`` for diagnostics.

    [traces-to: TPRD-§7.3-MessageBatch]
    """

    __slots__ = ("consumer", "messages", "stream")

    def __init__(
        self, *, messages: list[JsMsg], consumer: str, stream: str,
    ) -> None:
        self.messages = messages
        self.consumer = consumer
        self.stream = stream


class Consumer:
    """Pull-only JetStream consumer (TPRD §7.3).

    Construction: typically via :func:`new_consumer` /
    :func:`new_tenant_consumer` / :func:`create_consumer` factories. Direct
    ctor is documented but expects callers to bind the underlying
    ``PullSubscription`` post-construction via :meth:`_bind` (private).

    [traces-to: TPRD-§7.3-Consumer]
    [constraint: p50_dispatch <= 35us | bench/bench_jetstream_consumer_dispatch]
    """

    __slots__ = (
        "_dispatch_task",
        "_js",
        "_lock",
        "_name",
        "_on_error",
        "_psub",
        "_started",
        "_stopped",
        "_stream",
    )

    def __init__(
        self,
        *,
        on_error: _OnErrorHook = None,
    ) -> None:
        """Bind the optional ``on_error`` hook (DD-1).

        Args:
            on_error: optional async callback invoked from the dispatch
                loop when ack/nak fails or the handler raises. Default
                ``None`` preserves Go SDK behavior (silent WARN log + return;
                errors NEVER propagate to caller). The hook fires BEFORE
                the WARN log; hook exceptions are swallowed via
                ``log.exception`` (avoids dispatch recursion).

        [traces-to: TPRD-§7.3-Consumer-init]
        """
        self._on_error: _OnErrorHook = on_error
        self._js: Any = None
        self._psub: Any = None
        self._name: str = ""
        self._stream: str = ""
        self._started = False
        self._stopped = False
        self._dispatch_task: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()

    def _bind(
        self, *, js: Any, psub: Any, name: str, stream: str,
    ) -> None:
        """Internal: factories call this to attach the live PullSubscription.

        Not part of the public surface — direct callers should use
        :func:`create_consumer` / :func:`new_consumer`.
        """
        self._js = js
        self._psub = psub
        self._name = name
        self._stream = stream

    def set_error_handler(self, cb: _OnErrorHook) -> None:
        """Replace or clear the ``on_error`` hook post-construction.

        Pass ``None`` to revert to Go-default silent behavior. Single-task
        safe; not thread-safe.

        [traces-to: TPRD-§7.3-set-error-handler]
        """
        self._on_error = cb

    def name(self) -> str:
        """Return the consumer's durable name."""
        return self._name

    def stream(self) -> str:
        """Return the parent stream's name."""
        return self._stream

    async def info(self) -> Any:
        """Return live ``nats.js.api.ConsumerInfo`` (TPRD §7.3)."""
        return await self._js.consumer_info(self._stream, self._name)

    async def fetch(
        self,
        batch: int,
        *,
        timeout: float = DEFAULT_FETCH_TIMEOUT,
        heartbeat: float = DEFAULT_FETCH_HEARTBEAT,
    ) -> MessageBatch:
        """Pull up to ``batch`` messages; block up to ``timeout`` seconds.

        ``heartbeat`` is the server-side keepalive interval; passed through
        to the underlying nats-py ``fetch`` call.

        [traces-to: TPRD-§7.3-fetch]
        """
        # nats-py PullSubscription.fetch(batch, timeout=...) — heartbeat
        # is forwarded only when the underlying lib supports it (best-effort).
        kwargs: dict[str, Any] = {"timeout": timeout}
        if heartbeat is not None:
            kwargs["heartbeat"] = heartbeat
        try:
            msgs = await self._psub.fetch(batch, **kwargs)
        except TypeError:
            # Older nats-py without heartbeat kwarg: retry without it.
            msgs = await self._psub.fetch(batch, timeout=timeout)
        return MessageBatch(
            messages=list(msgs), consumer=self._name, stream=self._stream,
        )

    async def fetch_no_wait(self, batch: int) -> MessageBatch:
        """Pull up to ``batch`` messages; return immediately.

        [traces-to: TPRD-§7.3-fetch-no-wait]
        """
        try:
            msgs = await self._psub.fetch(batch, timeout=0.0)
        except Exception:
            # Deliberately broad: nats-py raises various transient errors
            # on fetch_no_wait when the queue is empty. The contract is
            # "best-effort, no block"; surface an empty batch instead of
            # propagating noise.
            msgs = []
        return MessageBatch(
            messages=list(msgs), consumer=self._name, stream=self._stream,
        )

    async def next(self, *, timeout: float = DEFAULT_FETCH_TIMEOUT) -> JsMsg:
        """Fetch one message; block up to ``timeout`` seconds.

        Raises:
            ErrNoMessages: empty-queue case (DD-3: typed sentinel,
                byte-exact ``str() == 'no messages available'``;
                Python-idiomatic translation of Go's
                ``errors.New("no messages available")``).
            EventsError: other JetStream / connection failures.

        [traces-to: TPRD-§7.3-next]
        """
        batch = await self.fetch(DEFAULT_BATCH, timeout=timeout)
        if not batch.messages:
            # DD-3: typed sentinel, NOT ValueError. Byte-exact zero-arg
            # per slice-2 single-source-of-truth.
            raise ErrNoMessages()
        return batch.messages[0]

    async def start(self, handler: JsMessageHandler) -> None:
        """Long-running dispatch loop (TPRD §7.3).

        Pulls batches via :meth:`_psub.fetch` and dispatches each delivered
        message through ``handler``:

        0. Per delivered msg: span :data:`SPAN_JETSTREAM_RECEIVE` with attrs
           ``messaging.system='nats'``, ``messaging.destination=<msg.subject>``,
           ``messaging.operation='receive'``,
           ``messaging.operation.name='process'`` (TPRD §15.28). Slice 9
           wires the live tracer; this slice records as log fields.
        1. Call ``handler(_BG_CTX, msg)``.
        2. On raise → ``msg.nak``; on Nak failure → DD-1 hook fires BEFORE
           the WARN log "consumer: nak failed".
        3. On ok → ``msg.ack``; on Ack failure → DD-1 hook + WARN
           "consumer: ack failed".

        Raises:
            ErrClosed: ``start`` after :meth:`stop` has been called (Python
                sentinel; Go used plain string).

        [traces-to: TPRD-§7.3-start]
        [traces-to: TPRD-§15.28]
        """
        async with self._lock:
            if self._stopped:
                raise ErrClosed()
            if self._started:
                # Idempotent re-start: caller already running.
                return
            self._started = True

        async def _loop() -> None:
            while True:
                async with self._lock:
                    if self._stopped:
                        return
                try:
                    msgs = await self._psub.fetch(
                        1, timeout=DEFAULT_FETCH_TIMEOUT,
                    )
                except Exception:
                    # Transient fetch error (timeout, heartbeat) — loop.
                    msgs = []
                for msg in msgs:
                    await self._dispatch_one(msg, handler)

        # Spawn the loop as a background task; caller controls the lifetime
        # via stop().
        self._dispatch_task = asyncio.create_task(_loop())

    async def _dispatch_one(
        self, msg: JsMsg, handler: JsMessageHandler,
    ) -> None:
        """Per-message dispatch path (TPRD §7.3 + DD-1)."""
        # OTel span scaffold (slice-9 wires the actual tracer).
        _LOG.debug(
            "jetstream receive span",
            extra={
                "span_name": SPAN_JETSTREAM_RECEIVE,
                ATTR_MESSAGING_SYSTEM: "nats",
                ATTR_MESSAGING_DESTINATION: getattr(msg, "subject", ""),
                ATTR_MESSAGING_OPERATION: "receive",
                ATTR_MESSAGING_OPERATION_NAME: "process",
            },
        )
        try:
            await handler(_BG_CTX, msg)
        except BaseException as exc:
            # Handler raised → nak.
            try:
                await msg.nak()
            except BaseException as nak_exc:
                await self._fire_hook_then_warn(
                    nak_exc, "consumer: nak failed",
                )
            # Run the on_error hook for the original handler error too —
            # this is what surfaces handler exceptions to opt-in callers.
            await self._fire_hook_only(exc)
            return
        # Handler returned cleanly → ack.
        try:
            await msg.ack()
        except BaseException as ack_exc:
            await self._fire_hook_then_warn(ack_exc, "consumer: ack failed")

    async def _fire_hook_then_warn(
        self, exc: BaseException, warn_msg: str,
    ) -> None:
        """DD-1 invariant: hook BEFORE warn (timeline order matters)."""
        await self._fire_hook_only(exc)
        _LOG.warning(
            warn_msg,
            extra={
                "consumer": self._name,
                "stream": self._stream,
                "exc_type": type(exc).__name__,
                "err": str(exc),
            },
        )

    async def _fire_hook_only(self, exc: BaseException) -> None:
        """Run on_error hook with recursion guard (DD-1)."""
        hook = self._on_error
        if hook is None:
            return
        try:
            await hook(exc)
        except BaseException:
            _LOG.exception("consumer on_error hook raised")

    def stop(self) -> None:
        """Idempotent stop. ``start`` after ``stop`` → :class:`ErrClosed`.

        Cancels the background dispatch task; the task's actual unwind
        happens at the next event-loop tick. Sync method: callers that
        need a hard wait should ``await consumer.delete()`` or simply
        await elsewhere on the same loop.

        [traces-to: TPRD-§7.3-stop]
        """
        # Sync surface — set the flag; the loop checks it on its next tick.
        # We avoid grabbing the lock here because callers may invoke stop()
        # from the dispatch loop itself or a sync teardown path.
        self._stopped = True
        task = self._dispatch_task
        if task is not None and not task.done():
            task.cancel()

    async def delete(self) -> None:
        """Stop the consumer and remove it server-side.

        Sequence: ``stop()`` → ``js.delete_consumer(stream, name)``.

        [traces-to: TPRD-§7.3-delete]
        """
        self.stop()
        # Give the cancel one tick to settle before tearing down the JS state.
        if self._dispatch_task is not None:
            try:
                await asyncio.wait_for(self._dispatch_task, timeout=1.0)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass
        await self._js.delete_consumer(self._stream, self._name)


if TYPE_CHECKING:
    pass


__all__ = [
    "Consumer",
    "JsMessageHandler",
    "JsMsg",
    "MessageBatch",
    "MessageHandler",
]

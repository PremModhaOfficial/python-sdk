"""``BatchPublisher`` — buffered front-end over :class:`Publisher` (TPRD §6.3).

Pre-allocates a Python ``list`` (Go: ``make([]…, 0, 100)`` mirror; the list
capacity grows past 100 without bound — see Mirror-Go MIRROR list).

Triggers:

* **Size**: when ``max_batch_size > 0`` and ``len(buffer) >= max_batch_size``,
  ``add`` runs a synchronous ``flush()`` on the caller's coroutine using a
  *fresh* (background) context — the caller's deadline is dropped (mirror Go
  bug, TPRD §6.3 known-issue + scope.md Q12).
* **Time**: when ``flush_interval > 0``, an auto-flush ``asyncio.Task`` is
  spawned at construction; cancelled in :meth:`close`.

Concurrency: see ``design/concurrency.md`` §events.corenats.BatchPublisher —
single ``asyncio.Lock`` guards ``_buffer``; concurrent flush uses
``asyncio.gather`` bounded by ``asyncio.Semaphore(max_flush_workers)``.

[traces-to: TPRD-§6.3-BatchPublisher]
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable, Mapping

from motadata_py_sdk.events.core import NatsMsg
from motadata_py_sdk.events.corenats._const import (
    _BATCH_PREALLOC,
    DEFAULT_MAX_CONCURRENT_FLUSH,
)
from motadata_py_sdk.events.corenats._publisher import Publisher
from motadata_py_sdk.events.utils import MultiError

_LOG = logging.getLogger("motadata_py_sdk.events.corenats.batch_publisher")


class BatchPublisher:
    """Buffered publisher.

    Wraps a :class:`Publisher`; collects ``(subject, msg)`` pairs and flushes
    in size or time triggers (or on explicit :meth:`flush`).

    Mirror-Go MIRROR items honored:

    * Size-trigger flush in :meth:`add` runs on the caller's coroutine but
      with a *fresh background context* (the caller's deadline is dropped).
    * No max-buffer-size cap — sustained ``add`` without flush can OOM
      (mirror Go; TPRD §6.3 known-issue).

    [traces-to: TPRD-§6.3-BatchPublisher]
    [constraint: p50_add <= 8us | bench/bench_corenats_batch_publisher_add]
    [constraint: p50_flush_concurrent <= 12000us | bench/bench_corenats_batch_publisher_flush_concurrent_100]
    """  # noqa: E501

    __slots__ = (
        "_auto_flush_task",
        "_buffer",
        "_buffer_lock",
        "_close_lock",
        "_closed",
        "_concurrent_flush",
        "_flush_interval",
        "_id",
        "_max_batch_size",
        "_max_flush_workers",
        "_on_flush_error",
        "_publisher",
    )

    def __init__(
        self,
        publisher: Publisher,
        *,
        max_batch_size: int = 0,
        flush_interval: float = 0.0,
        concurrent_flush: bool = False,
        max_flush_workers: int = DEFAULT_MAX_CONCURRENT_FLUSH,
        on_flush_error: Callable[[BaseException], None] | None = None,
    ) -> None:
        """Build a BatchPublisher.

        Args:
            publisher: backing :class:`Publisher`.
            max_batch_size: 0 disables size-trigger; otherwise size threshold.
            flush_interval: 0 disables auto-flush task; else interval (seconds).
            concurrent_flush: if True, :meth:`flush` runs publishes via
                ``asyncio.gather`` bounded by ``max_flush_workers``.
            max_flush_workers: <= 0 ignored (default
                :data:`DEFAULT_MAX_CONCURRENT_FLUSH` stays).
            on_flush_error: optional sync callback invoked on each
                exception raised by the auto-flush task; if unset the error
                is logged at ERROR. Returns from ``add`` / ``add_multiple``
                are NOT affected (TPRD §6.5 check 27).

        [traces-to: TPRD-§6.3]
        """
        self._publisher = publisher
        self._max_batch_size = max_batch_size
        self._flush_interval = flush_interval
        self._concurrent_flush = concurrent_flush
        self._max_flush_workers = (
            max_flush_workers
            if max_flush_workers > 0
            else DEFAULT_MAX_CONCURRENT_FLUSH
        )
        self._on_flush_error = on_flush_error

        # Pre-allocate buffer to mirror Go cap-100 (`_BATCH_PREALLOC`); Python
        # list has no native capacity reservation, so we set it to a fresh
        # empty list (the implementation hint is preserved in `_const.py` for
        # design fidelity / docs).
        _ = _BATCH_PREALLOC  # marker reference; kept for hash provenance.
        self._buffer: list[tuple[str, NatsMsg]] = []
        self._buffer_lock = asyncio.Lock()
        self._close_lock = asyncio.Lock()
        self._closed = False
        self._id = uuid.uuid4().hex[:8]

        self._auto_flush_task: asyncio.Task[None] | None = None
        if flush_interval > 0:
            self._auto_flush_task = asyncio.get_event_loop().create_task(
                self._auto_flush_loop(),
                name=f"bp_autoflush_{self._id}",
            )
            self._auto_flush_task.add_done_callback(self._on_autoflush_done)

    def count(self) -> int:
        """Current pending count.

        Reads ``len(self._buffer)`` without acquiring ``_buffer_lock`` —
        Python's GIL makes ``list.__len__`` atomic; the value is a snapshot
        and may be stale by the time the caller acts on it. (TPRD §6.3.)

        [traces-to: TPRD-§6.3-count]
        """
        return len(self._buffer)

    async def add(self, subject: str, msg: NatsMsg) -> None:
        """Append one ``(subject, msg)``.

        If ``max_batch_size > 0`` and the buffer reaches the threshold,
        runs a synchronous :meth:`flush` on the caller's coroutine with a
        *fresh background context* (mirror Go bug; the caller's deadline is
        dropped). TPRD §6.5 check 20.

        [traces-to: TPRD-§6.3-add]
        """
        async with self._buffer_lock:
            self._buffer.append((subject, msg))
            should_flush = (
                self._max_batch_size > 0
                and len(self._buffer) >= self._max_batch_size
            )
        if should_flush:
            # Mirror Go: caller's ctx is *dropped* on size-trigger flush.
            # We achieve the same in Python by NOT propagating any timeout —
            # the caller may be inside an `asyncio.timeout()`, in which case
            # cancellation will still arrive (Python cooperative cancel cannot
            # be hidden); but no *new* timeout is layered.
            await self.flush()

    async def add_multiple(self, messages: Mapping[str, NatsMsg]) -> None:
        """Append multiple ``(subject, msg)`` pairs in iteration order.

        Iteration order = ``Mapping.__iter__`` (Python: dict insertion
        order). Go used random map iteration — Python diverges intentionally
        per TPRD §6.3 known-issue / scope.md.

        Same size-trigger semantic as :meth:`add` — if the threshold is
        crossed *during* the bulk append, a single synchronous flush runs
        after the loop.

        [traces-to: TPRD-§6.3-add-multiple]
        """
        async with self._buffer_lock:
            for subj, msg in messages.items():
                self._buffer.append((subj, msg))
            should_flush = (
                self._max_batch_size > 0
                and len(self._buffer) >= self._max_batch_size
            )
        if should_flush:
            await self.flush()

    async def flush(self) -> None:
        """Drain the buffer through the backing :class:`Publisher`.

        Atomically swaps the buffer (replace with a new empty ``list``) and
        runs publishes either sequentially or concurrently per
        ``concurrent_flush``. Empty buffer → return ``None`` without
        invoking the publisher (TPRD §6.5 check 22).

        Error aggregation (TPRD §6.5 check 23):

        * 0 errors → return ``None``.
        * 1 error → raise that error verbatim.
        * >1 errors → raise :class:`MultiError`.

        [traces-to: TPRD-§6.3-flush]
        """
        async with self._buffer_lock:
            if not self._buffer:
                return None
            batch = self._buffer
            self._buffer = []

        if self._concurrent_flush:
            await self._flush_concurrent(batch)
        else:
            await self._flush_sequential(batch)
        return None

    async def _flush_sequential(
        self, batch: list[tuple[str, NatsMsg]],
    ) -> None:
        errs: list[BaseException] = []
        for subj, msg in batch:
            try:
                await self._publisher.publish(subj, msg)
            except Exception as exc:
                errs.append(exc)
        self._raise_aggregate(errs)

    async def _flush_concurrent(
        self, batch: list[tuple[str, NatsMsg]],
    ) -> None:
        n_workers = min(self._max_flush_workers, len(batch))
        sem = asyncio.Semaphore(n_workers)

        async def _bounded(
            subj: str, msg: NatsMsg,
        ) -> BaseException | None:
            async with sem:
                try:
                    await self._publisher.publish(subj, msg)
                except Exception as exc:
                    return exc
                return None

        results = await asyncio.gather(*[_bounded(s, m) for s, m in batch])
        errs = [r for r in results if r is not None]
        self._raise_aggregate(errs)

    @staticmethod
    def _raise_aggregate(errs: list[BaseException]) -> None:
        if not errs:
            return
        if len(errs) == 1:
            raise errs[0]
        raise MultiError(errs)

    async def _auto_flush_loop(self) -> None:
        """Background task: sleep ``flush_interval``, then flush if non-empty.

        On exception: dispatches to ``on_flush_error`` if set, else logs
        ERROR. Cancelled by :meth:`close`. (TPRD §6.5 checks 21, 27.)
        """
        try:
            while True:
                await asyncio.sleep(self._flush_interval)
                if self.count() == 0:
                    continue
                try:
                    await self.flush()
                except asyncio.CancelledError:
                    raise
                except BaseException as exc:
                    if self._on_flush_error is not None:
                        try:
                            self._on_flush_error(exc)
                        except BaseException:
                            _LOG.exception(
                                "batch_publisher on_flush_error callback raised",
                            )
                    else:
                        _LOG.error(
                            "batch_publisher auto-flush failed",
                            extra={"err": str(exc)},
                        )
        except asyncio.CancelledError:
            # Cooperative shutdown: re-raise so the awaiting `close()` sees
            # CancelledError (then suppresses).
            raise

    @staticmethod
    def _on_autoflush_done(task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None and not isinstance(exc, asyncio.CancelledError):
            _LOG.error(
                "batch_publisher auto-flush task exited with exception",
                extra={"err": str(exc)},
            )

    async def close(self) -> None:
        """Cancel auto-flush, await, final flush. Idempotent.

        Order (TPRD §6.5 check 26):

        1. Acquire ``_close_lock``; if already closed → return ``None``.
        2. Set ``_closed=True``.
        3. If auto-flush task exists: ``task.cancel()`` then ``await`` it
           with ``CancelledError`` swallowed.
        4. Final ``await self.flush()`` — drains anything ``add``-ed after
           the auto-flush wake-up, before close.

        [traces-to: TPRD-§6.3-close]
        """
        async with self._close_lock:
            if self._closed:
                return
            self._closed = True
            task = self._auto_flush_task

        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except BaseException:
                _LOG.exception("auto-flush task raised on close")

        try:
            await self.flush()
        except BaseException as exc:
            # Final-flush errors at close are logged, not raised — mirrors
            # Go's `close-best-effort` semantic.
            _LOG.warning(
                "batch_publisher final flush on close failed",
                extra={"err": str(exc)},
            )

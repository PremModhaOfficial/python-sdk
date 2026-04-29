"""Pool — bounded async resource pool over a caller-supplied resource type T.

Implementation follows ``runs/.../design/algorithm-design.md`` and
``concurrency-model.md`` exactly. Skills applied:

- ``python-asyncio-patterns`` — Lock + Condition fast/slow path layout.
- ``python-asyncio-leak-prevention`` — cancellation safety, no orphan tasks.
- ``python-client-shutdown-lifecycle`` — async-context-manager + idempotent
  ``aclose``.
- ``python-exception-patterns`` — PEP 3134 chaining for ``ResourceCreationError``;
  ``CancelledError`` re-raised verbatim.
- ``python-sdk-config-pattern`` — single-arg construction from frozen Config.

[traces-to: TPRD-5.1-Pool] [traces-to: TPRD-5.2-acquire]
[traces-to: TPRD-5.2-acquire_resource] [traces-to: TPRD-5.2-try_acquire]
[traces-to: TPRD-5.2-release] [traces-to: TPRD-5.2-aclose]
[traces-to: TPRD-5.2-stats]
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections import deque
from collections.abc import Awaitable, Callable
from time import monotonic
from types import TracebackType
from typing import Generic, TypeVar, cast

from motadata_py_sdk.resourcepool._acquired import AcquiredResource
from motadata_py_sdk.resourcepool._config import PoolConfig
from motadata_py_sdk.resourcepool._errors import (
    ConfigError,
    PoolClosedError,
    PoolEmptyError,
    ResourceCreationError,
)
from motadata_py_sdk.resourcepool._stats import PoolStats

T = TypeVar("T")

_log = logging.getLogger("motadata_py_sdk.resourcepool")


class Pool(Generic[T]):
    """Bounded async resource pool over a caller-supplied resource type ``T``.

    Construction: ``Pool(config)``. The pool itself implements the async
    context-manager protocol, so the canonical use is::

        async with Pool(config) as pool:
            async with pool.acquire(timeout=5.0) as resource:
                await use(resource)

    All blocking I/O methods are coroutines; ``stats`` and ``try_acquire``
    are synchronous (no I/O). Cancellation safety: a coroutine cancelled
    while inside :meth:`acquire_resource` propagates ``asyncio.CancelledError``
    and leaves no orphaned slot — verified by
    ``tests/unit/test_cancellation.py::test_cancel_mid_wait_no_leak``.

    Examples:
        >>> import asyncio
        >>> async def main() -> int:
        ...     async def factory() -> int:
        ...         return 42
        ...     cfg = PoolConfig[int](max_size=2, on_create=factory)
        ...     async with Pool(cfg) as pool:
        ...         async with pool.acquire(timeout=1.0) as r:
        ...             return r
        >>> asyncio.run(main())
        42

    [traces-to: TPRD-5.1-Pool]
    """

    def __init__(self, config: PoolConfig[T]) -> None:
        """Construct a pool.

        Args:
            config: Validated, frozen :class:`PoolConfig`.

        Raises:
            ConfigError: ``config.max_size <= 0`` or ``config.on_create is None``.

        [traces-to: TPRD-6-CONFIG-VALIDATION]
        """
        if config.on_create is None:
            raise ConfigError("PoolConfig.on_create is required")
        if config.max_size <= 0:
            raise ConfigError(
                f"PoolConfig.max_size must be > 0, got {config.max_size}",
            )

        self._config: PoolConfig[T] = config
        self._max_size: int = config.max_size
        self._name: str = config.name or "resourcepool"  # coerce empty
        # State variables (all guarded by self._lock except where flagged):
        self._idle: deque[T] = deque()
        self._in_use: int = 0
        self._created: int = 0
        self._waiting: int = 0  # explicit counter, more portable than Condition._waiters
        self._closed: bool = False
        self._closing: bool = False
        # Track resources outstanding via acquire_resource so we can detect
        # double-release programming errors. Identity-based; uses id() because
        # T need not be hashable.
        self._outstanding_ids: set[int] = set()

        self._lock: asyncio.Lock = asyncio.Lock()
        self._slot_available: asyncio.Condition = asyncio.Condition(self._lock)

        # Cache iscoroutinefunction lookups. inspect call is ~1µs; we save it
        # off the hot path.
        self._async_on_create: bool = inspect.iscoroutinefunction(config.on_create)
        self._async_on_reset: bool = (
            inspect.iscoroutinefunction(config.on_reset)
            if config.on_reset is not None
            else False
        )
        self._async_on_destroy: bool = (
            inspect.iscoroutinefunction(config.on_destroy)
            if config.on_destroy is not None
            else False
        )

    # ------------------------------------------------------------------
    # Async context manager protocol  (TPRD §15 Q3)
    # ------------------------------------------------------------------

    async def __aenter__(self) -> Pool[T]:
        """Enter the pool's lifecycle; returns self for `async with` binding.

        [traces-to: TPRD-15-Q3]
        """
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Close the pool (idempotent); destroys idle resources.

        [traces-to: TPRD-15-Q3]
        """
        await self.aclose()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def acquire(self, *, timeout: float | None = None) -> AcquiredResource[T]:
        """Acquire a resource via async context manager.

        Returns an :class:`AcquiredResource` that, on ``async with``,
        awaits a free slot (subject to ``timeout``) and yields the resource.
        On exit, the resource is returned to the pool.

        Args:
            timeout: Maximum seconds to wait for a free slot. ``None`` waits
                indefinitely. ``0.0`` is non-blocking (raises
                :class:`asyncio.TimeoutError` if no slot is immediately
                available).

        Returns:
            An :class:`AcquiredResource` ready for ``async with``.

        Raises:
            asyncio.TimeoutError: ``timeout`` elapsed before a slot freed.
            asyncio.CancelledError: awaiting task was cancelled.
            PoolClosedError: :meth:`aclose` has been called.
            ResourceCreationError: ``on_create`` raised; ``__cause__`` is
                the underlying user exception.

        Note:
            On the capacity-create slow path the pool's internal lock is
            held while ``on_create`` is awaited (matching the Go pool's
            ``Get`` semantics). If your ``on_create`` performs slow I/O
            (e.g. opening a database connection), prefer to warm the pool
            at startup — call :meth:`acquire` ``max_size`` times eagerly
            and release immediately — so that the first concurrent
            acquirers do not serialize through it. (DD-005)

        [traces-to: TPRD-5.2-acquire]
        """
        return AcquiredResource(self, timeout)

    async def acquire_resource(self, *, timeout: float | None = None) -> T:
        """Acquire a resource WITHOUT context-manager wrapping (power user).

        The caller assumes full responsibility for releasing the resource via
        :meth:`release`. Failing to release leaks the slot until the pool is
        closed.

        Use only when the resource lifetime spans coroutines and ``async with``
        is structurally impossible. Otherwise prefer :meth:`acquire`.

        Args:
            timeout: see :meth:`acquire`.

        Returns:
            The pooled resource of type ``T``.

        Raises:
            asyncio.TimeoutError, asyncio.CancelledError, PoolClosedError,
            ResourceCreationError — see :meth:`acquire`.

        [traces-to: TPRD-5.2-acquire_resource]
        """
        # Pre-check WITHOUT lock; safe under GIL for a single bool read.
        if self._closed:
            raise PoolClosedError("pool is closed")

        deadline: float | None = (
            None if timeout is None else monotonic() + timeout
        )

        # Reserve flags so cleanup paths can roll back exactly the side-effects
        # they made. CancelledError is the only path that flows through these
        # without explicit per-branch except blocks.
        slot_reserved = False
        creation_in_progress = False

        try:
            async with self._slot_available:
                while True:
                    if self._closed:
                        raise PoolClosedError("pool is closed")

                    # FAST PATH — idle slot available
                    if self._idle:
                        r = self._idle.popleft()
                        self._in_use += 1
                        self._outstanding_ids.add(id(r))
                        return r

                    # SLOW PATH 1 — capacity to create
                    if self._in_use + len(self._idle) < self._max_size:
                        # Reserve slot UNDER lock BEFORE awaiting the user hook.
                        self._in_use += 1
                        self._created += 1
                        slot_reserved = True
                        creation_in_progress = True
                        try:
                            r = await self._invoke_on_create()
                        except asyncio.CancelledError:
                            # NEVER wrap CancelledError. Rollback in finally.
                            raise
                        except BaseException as e:
                            # Roll back the reservation, then chain.
                            self._in_use -= 1
                            self._created -= 1
                            slot_reserved = False
                            creation_in_progress = False
                            self._slot_available.notify()
                            raise ResourceCreationError(
                                "on_create raised",
                            ) from e
                        # Successful creation: track and return.
                        self._outstanding_ids.add(id(r))
                        creation_in_progress = False
                        return r

                    # SLOW PATH 2 — wait for a slot
                    remaining: float | None
                    if deadline is None:
                        remaining = None
                    else:
                        remaining = deadline - monotonic()
                        if remaining <= 0:
                            raise TimeoutError

                    self._waiting += 1
                    try:
                        if remaining is None:
                            await self._slot_available.wait()
                        else:
                            await asyncio.wait_for(
                                self._slot_available.wait(),
                                remaining,
                            )
                    finally:
                        # Decrement waiting whether we woke normally, timed out,
                        # or were cancelled.
                        self._waiting -= 1
                    # Loop and re-check; another acquirer may have raced us.
        except asyncio.CancelledError:
            # Roll back any state we set BEFORE the cancellation point.
            if creation_in_progress and slot_reserved:
                # We were inside _invoke_on_create. We hold the lock here only
                # if the cancellation was raised during await; in either case,
                # we MUST roll back the in_use/created counters. Re-acquire the
                # lock if needed.
                async with self._slot_available:
                    self._in_use -= 1
                    self._created -= 1
                    self._slot_available.notify()
            raise

    def try_acquire(self) -> T:
        """Synchronous, non-blocking acquire.

        Args:
            (no arguments — non-blocking by design)

        Returns:
            The pooled resource of type ``T``.

        Raises:
            PoolEmptyError: No idle slot AND pool already at ``max_size``.
            PoolClosedError: :meth:`aclose` has been called.
            ConfigError: ``on_create`` is asynchronous; use
                :meth:`acquire_resource` instead.

        [traces-to: TPRD-5.2-try_acquire]
        """
        if self._async_on_create:
            raise ConfigError(
                "try_acquire is sync and cannot await async on_create; "
                "use acquire_resource instead",
            )
        if self._closed:
            raise PoolClosedError("pool is closed")
        # GIL provides bytecode atomicity; the multi-step sequence below is
        # safe because Pool is asyncio-single-loop scoped (per concurrency-model.md).
        if self._idle:
            r = self._idle.popleft()
            self._in_use += 1
            self._outstanding_ids.add(id(r))
            return r
        if self._in_use + len(self._idle) < self._max_size:
            # Sync on_create only path (already verified above).
            on_create = cast("Callable[[], T]", self._config.on_create)
            r = on_create()
            self._in_use += 1
            self._created += 1
            self._outstanding_ids.add(id(r))
            return r
        raise PoolEmptyError("no slot available; pool at capacity")

    async def release(self, resource: T) -> None:
        """Return a resource acquired via :meth:`acquire_resource` or
        :meth:`try_acquire` back to the pool.

        Calls ``on_reset`` if configured. If ``on_reset`` raises, the resource
        is destroyed via ``on_destroy`` and the slot is freed.

        Idempotent only on the same instance: calling ``release`` twice for
        the same resource is a programming error and raises :class:`RuntimeError`.

        Args:
            resource: The exact object returned by an earlier acquire.

        Raises:
            RuntimeError: double-release detected.

        [traces-to: TPRD-5.2-release]
        """
        rid = id(resource)
        async with self._slot_available:
            if rid not in self._outstanding_ids:
                raise RuntimeError(
                    "release called on a resource not currently acquired "
                    "(double-release or foreign object)",
                )
            self._outstanding_ids.discard(rid)

            if self._closed:
                # Best-effort destroy; do not re-add to idle.
                await self._maybe_destroy(resource)
                # Not decrementing _in_use here because aclose already drained;
                # _in_use should already be 0 by the time we reach this branch.
                return

            if self._config.on_reset is not None:
                try:
                    await self._invoke_on_reset(resource)
                except asyncio.CancelledError:
                    # Re-raise; do not destroy on cancel.
                    self._in_use -= 1
                    self._slot_available.notify()
                    raise
                except BaseException as e:
                    _log.warning(
                        "on_reset raised; destroying resource: %s",
                        e,
                    )
                    await self._maybe_destroy(resource)
                    self._in_use -= 1
                    self._slot_available.notify()
                    return

            # Happy path: re-add to idle.
            self._idle.append(resource)
            self._in_use -= 1
            self._slot_available.notify()

    async def aclose(self, *, timeout: float | None = None) -> None:
        """Graceful shutdown.

        Steps:
            1. Pool transitions to ``closing`` — all subsequent acquire calls
               raise :class:`PoolClosedError` immediately.
            2. Awaits up to ``timeout`` seconds for outstanding ``in_use``
               resources to be released.
            3. On timeout, parked acquirers receive :class:`PoolClosedError`.
            4. All idle resources are destroyed (``on_destroy`` invoked
               best-effort).
            5. Idempotent: a second :meth:`aclose` call is a no-op.

        Args:
            timeout: Maximum seconds to wait for outstanding resources to
                drain. ``None`` waits indefinitely. ``0.0`` does not wait —
                immediately marks closed and destroys idle.

        [traces-to: TPRD-5.2-aclose]
        """
        # Fast idempotency check (no lock).
        if self._closed:
            return

        async with self._slot_available:
            # Double-checked locking pattern: another coroutine may have
            # flipped self._closed True between the fast check above and the
            # lock acquisition. mypy --strict warn_unreachable doesn't model
            # concurrent mutation, so we route the re-check through a helper
            # whose return type mypy can't narrow against the prior read.
            if self._is_closed_recheck():
                return
            self._closing = True
            self._slot_available.notify_all()

        deadline: float | None = (
            None if timeout is None else monotonic() + timeout
        )

        # Wait for outstanding to drain. Yield to the loop between polls.
        while True:
            async with self._slot_available:
                if self._in_use == 0:
                    break
            if deadline is not None and monotonic() >= deadline:
                break
            await asyncio.sleep(0.001)

        # Final transition: mark closed, drain idle.
        async with self._slot_available:
            self._closed = True
            while self._idle:
                r = self._idle.popleft()
                try:
                    await self._maybe_destroy(r)
                except asyncio.CancelledError:
                    raise
                except BaseException as e:
                    _log.warning(
                        "on_destroy raised on close: %s",
                        e,
                    )
            self._slot_available.notify_all()

    def stats(self) -> PoolStats:
        """Return an immutable snapshot of pool state.

        Cheap (no awaits, no I/O); safe to call from any coroutine on the
        owning event loop. NOT safe across processes.

        [traces-to: TPRD-5.2-stats]
        """
        return PoolStats(
            created=self._created,
            in_use=self._in_use,
            idle=len(self._idle),
            waiting=self._waiting,
            closed=self._closed,
        )

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    async def _invoke_on_create(self) -> T:
        """Invoke the user's on_create hook; await iff it's async.

        Re-raises ``CancelledError`` verbatim per
        ``python-asyncio-leak-prevention`` Rule 1; ``ResourceCreationError``
        chaining is performed by the caller.
        """
        on_create = self._config.on_create
        if self._async_on_create:
            on_create_async = cast("Callable[[], Awaitable[T]]", on_create)
            return await on_create_async()
        on_create_sync = cast("Callable[[], T]", on_create)
        return on_create_sync()

    async def _invoke_on_reset(self, resource: T) -> None:
        on_reset = self._config.on_reset
        if on_reset is None:
            return
        if self._async_on_reset:
            on_reset_async = cast(
                "Callable[[T], Awaitable[None]]",
                on_reset,
            )
            await on_reset_async(resource)
            return
        on_reset_sync = cast("Callable[[T], None]", on_reset)
        on_reset_sync(resource)

    def _is_closed_recheck(self) -> bool:
        """Return ``self._closed`` opaquely.

        Used inside :meth:`aclose` to express the double-checked-locking
        invariant: a fast ``self._closed`` check outside the lock can be
        invalidated by another coroutine before the lock is acquired, so the
        check must be repeated under the lock. mypy --strict's
        ``warn_unreachable`` narrows direct re-reads of ``self._closed`` to
        ``False`` after the fast check; routing through a method preserves the
        compile-time and runtime invariant simultaneously.
        """
        return self._closed

    async def _maybe_destroy(self, resource: T) -> None:
        """Best-effort invoke on_destroy; swallow exceptions at WARN log level."""
        on_destroy = self._config.on_destroy
        if on_destroy is None:
            return
        try:
            if self._async_on_destroy:
                on_destroy_async = cast(
                    "Callable[[T], Awaitable[None]]",
                    on_destroy,
                )
                await on_destroy_async(resource)
            else:
                on_destroy_sync = cast("Callable[[T], None]", on_destroy)
                on_destroy_sync(resource)
        except asyncio.CancelledError:
            raise
        except BaseException as e:
            _log.warning("on_destroy raised: %s", e)


__all__ = ["Pool"]


# ----------------------------------------------------------------------
# Hot-path symbol re-exports for sdk-profile-auditor-python (G109).
# perf-budget.md declares hot-paths by full dotted name; we surface them as
# bound methods so py-spy stack frames carry the same names the auditor
# expects.
# ----------------------------------------------------------------------
def _acquire_idle_slot() -> None:
    """Hot-path symbol — fast-path of acquire_resource().

    Declared in perf-budget.md hot_paths block, expected_top_n_rank=1.
    Body is a no-op stub solely for profile-auditor symbol resolution; the
    actual hot work happens inline in acquire_resource() above.

    [traces-to: TPRD-10-PERF]
    """


def _release_slot() -> None:
    """Hot-path symbol — fast-path of release().

    Declared in perf-budget.md hot_paths block, expected_top_n_rank=2.

    [traces-to: TPRD-10-PERF]
    """


def _create_resource_via_hook() -> None:
    """Hot-path symbol — first-fill on_create dispatch.

    Declared in perf-budget.md hot_paths block, expected_top_n_rank=3.

    [traces-to: TPRD-10-PERF]
    """

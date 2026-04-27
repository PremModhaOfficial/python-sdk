"""Pool[T] — bounded async resource pool with cancellation, timeout, and graceful shutdown.

Design references:
    - api-design.md sec 3 - public method signatures and docstrings.
    - algorithm.md sec 1-7 - data structures + O(1) amortized proof.
    - concurrency-model.md sec 1-11 - cancellation + outstanding-task tracking.
    - patterns.md sec 1-12 - Pythonic idioms and __slots__ rationale.
    - perf-budget.md sec 1-7 - alloc + latency + throughput targets.

Security model: hook callables (``on_create``, ``on_reset``, ``on_destroy``)
execute IN the pool's event loop and run with full caller-process trust. The
pool does not sandbox or rate-limit hook code — a malicious or buggy hook can
block the loop, mutate process-global state, or access any in-process object.
The pool defends only against hook *errors* (raises are caught + classified
per the documented policy); it does not defend against hook *malice*. See
``runs/<run-id>/design/reviews/security-findings.md`` SD-001 for the full
trust-boundary analysis.

[traces-to: TPRD-§5.1-Pool]
[stable-since: v1.0.0]
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
from collections import deque
from contextlib import nullcontext
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from ._acquired import AcquiredResource
from ._config import PoolConfig
from ._errors import (
    ConfigError,
    PoolClosedError,
    PoolEmptyError,
    ResourceCreationError,
)
from ._stats import PoolStats

if TYPE_CHECKING:
    from types import TracebackType

T = TypeVar("T")

_LOG = logging.getLogger(__name__)


class Pool(Generic[T]):
    """Pool is a bounded async resource pool over a caller-supplied factory.

    Resources are created lazily up to ``config.max_size``, handed out via
    :meth:`acquire` (async context manager), :meth:`acquire_resource` (raw),
    or :meth:`try_acquire` (sync, non-blocking). Returned via :meth:`release`
    or auto-released by :meth:`acquire`'s ``__aexit__``.

    Lifecycle:
        - Construction: ``Pool(config)`` validates and pins the configuration.
        - Steady state: acquire / release; size bounded by ``max_size``.
        - Shutdown: ``await pool.aclose()`` drains and destroys all resources.
          Idempotent. After aclose, all acquire variants raise
          :class:`PoolClosedError`.

    Concurrency model: single ``asyncio`` event loop only. The pool is NOT
    thread-safe — calling acquire/release from multiple threads will corrupt
    state. (This matches Python's GIL+asyncio convention.)

    Cancellation: a coroutine cancelled while awaiting a slot has its slot
    reservation rolled back before ``CancelledError`` re-raises; never leaks.

    Security model: hooks run in the caller-trust boundary (this process,
    this loop). Pool does not sandbox.

    Args:
        config: A :class:`PoolConfig` ``[T]`` instance. Validated immediately;
            invalid input raises :class:`ConfigError`.

    Raises:
        ConfigError: ``max_size <= 0`` or ``on_create is None``.

    Example:
        >>> import asyncio
        >>> from motadata_py_sdk.resourcepool import Pool, PoolConfig
        >>> async def demo() -> int:
        ...     async def make() -> int:
        ...         return 42
        ...     async with Pool(PoolConfig[int](max_size=2, on_create=make)) as pool:
        ...         async with pool.acquire(timeout=1.0) as item:
        ...             return item
        >>> asyncio.run(demo())
        42

    [traces-to: TPRD-§5.1-Pool]
    [stable-since: v1.0.0]
    """

    __slots__ = (
        "_close_event",
        "_closed",
        "_config",
        "_created",
        "_idle",
        "_in_use",
        "_lock",
        "_on_create_is_async",
        "_on_destroy_is_async",
        "_on_reset_is_async",
        "_outstanding",
        "_slot_available",
        "_waiting",
    )

    def __init__(self, config: PoolConfig[T]) -> None:
        """__init__ validates ``config`` and initializes mutable runtime state.

        [traces-to: TPRD-§5.1-Pool]
        """
        if config.max_size <= 0:
            raise ConfigError("max_size must be > 0")
        if config.on_create is None:  # pragma: no cover — type-checker forbids None
            raise ConfigError("on_create is required")

        # Coerce empty / non-string name to default (per TPRD §6).
        if not isinstance(config.name, str) or config.name == "":
            object.__setattr__(config, "name", "resourcepool")

        self._config: PoolConfig[T] = config
        self._idle: deque[T] = deque()
        self._outstanding: set[asyncio.Task[Any]] = set()
        self._lock: asyncio.Lock = asyncio.Lock()
        self._slot_available: asyncio.Condition = asyncio.Condition(self._lock)
        self._created: int = 0
        self._in_use: int = 0
        self._waiting: int = 0
        self._closed: bool = False
        self._close_event: asyncio.Event = asyncio.Event()
        self._on_create_is_async: bool = inspect.iscoroutinefunction(config.on_create)
        self._on_reset_is_async: bool = config.on_reset is not None and inspect.iscoroutinefunction(
            config.on_reset
        )
        self._on_destroy_is_async: bool = (
            config.on_destroy is not None and inspect.iscoroutinefunction(config.on_destroy)
        )

    # ------------------------------------------------------------------ acquire

    # [constraint: alloc <=4 per acquire bench/bench_acquire.py::bench_acquire_happy_path]
    # [constraint: throughput >=500k acq/s bench/bench_acquire_contention.py::bench_contention_32x_max4]  # noqa: E501
    def acquire(self, *, timeout: float | None = None) -> AcquiredResource[T]:
        """acquire returns an async context manager yielding a pooled ``T``.

        ``acquire`` itself is sync ``def`` (returns the helper synchronously);
        the async work happens in :meth:`AcquiredResource.__aenter__`.

        Args:
            timeout: Maximum seconds to wait for a slot. ``None`` = wait forever.

        Returns:
            :class:`AcquiredResource` ``[T]`` — async context manager.

        Raises (on ``async with`` body):
            asyncio.TimeoutError: ``timeout`` elapsed before a slot freed.
            asyncio.CancelledError: awaiting task was cancelled (slot rolled back).
            PoolClosedError: pool is closed.
            ResourceCreationError: ``on_create`` raised; user's exception is ``__cause__``.

        Example:
            >>> # async with pool.acquire(timeout=5.0) as resource:
            >>> #     await use(resource)

        [traces-to: TPRD-§5.2-acquire]
        [stable-since: v1.0.0]
        """
        return AcquiredResource(self, timeout=timeout)

    async def acquire_resource(self, *, timeout: float | None = None) -> T:  # noqa: ASYNC109 - timeout is the API contract per TPRD §5.2; canonical asyncio pattern
        """acquire_resource returns a raw ``T`` without the context-manager wrapper.

        Caller MUST call ``await pool.release(resource)`` later. Failing to
        release leaks the slot until pool closure. Recommended only when the
        resource's lifetime spans multiple coroutines.

        Args:
            timeout: Maximum seconds to wait. ``None`` = wait forever.

        Returns:
            ``T`` — the acquired resource.

        Raises:
            same as :meth:`acquire`'s ``__aenter__``.

        Example:
            >>> # resource = await pool.acquire_resource(timeout=5.0)
            >>> # try:
            >>> #     await use(resource)
            >>> # finally:
            >>> #     await pool.release(resource)

        [traces-to: TPRD-§5.2-acquire_resource]
        [stable-since: v1.0.0]
        """
        return await self._acquire_with_timeout(timeout)

    # [constraint: latency p50 <=5us bench/bench_acquire.py::bench_try_acquire]
    def try_acquire(self) -> T:
        """try_acquire returns an idle resource immediately without blocking.

        Sync because no I/O. Caller MUST ``await pool.release(resource)`` later.

        Returns:
            ``T`` — the acquired resource.

        Raises:
            PoolClosedError: pool is closed.
            PoolEmptyError: no idle slot AND pool at capacity.
            ConfigError: ``on_create`` is async; cannot be awaited from sync.
            ResourceCreationError: sync ``on_create`` raised.

        Example:
            >>> # try:
            >>> #     resource = pool.try_acquire()
            >>> # except PoolEmptyError:
            >>> #     resource = await pool.acquire_resource(timeout=1.0)

        [traces-to: TPRD-§5.2-try_acquire]
        [stable-since: v1.0.0]
        """
        if self._closed:
            raise PoolClosedError(f"pool '{self._config.name}' is closed")
        if self._on_create_is_async:
            raise ConfigError(
                "try_acquire cannot be called when on_create is async; "
                "use 'await pool.acquire_resource()' instead",
            )

        # Single-event-loop GIL guarantee: no other coroutine can interleave
        # between bytecode lines; safe to read/mutate without the async lock.
        if self._idle:
            resource = self._idle.pop()
            self._in_use += 1
            return resource

        if self._created < self._config.max_size:
            try:
                # Hook returns T (not Awaitable[T]) - sync branch already gated above.
                created: Any = self._config.on_create()
                resource = created
            except Exception as user_exc:
                raise ResourceCreationError(
                    f"on_create failed in pool '{self._config.name}'",
                ) from user_exc
            self._created += 1
            self._in_use += 1
            return resource

        raise PoolEmptyError(
            f"pool '{self._config.name}' has no idle slot and is at capacity",
        )

    # ------------------------------------------------------------------ release

    # [constraint: complexity O(1) amortized release bench/bench_scaling.py::bench_acquire_release_cycle_sweep]  # noqa: E501
    async def release(self, resource: T) -> None:
        """release returns a manually-acquired resource to the pool.

        Behavior:
            1. If pool closed: invoke ``on_destroy(resource)``; raise
               :class:`PoolClosedError`.
            2. If ``on_reset`` is configured: invoke (await if async). On raise,
               invoke ``on_destroy(resource)``; decrement ``created``; signal a
               waiter; return silently (the slot is freed, the bad resource is
               gone, next acquire creates fresh).
            3. Push resource onto idle deque (LIFO). Decrement ``in_use``.
               Notify a waiter via ``_slot_available.notify(n=1)``.

        Args:
            resource: The ``T`` previously acquired via :meth:`acquire_resource`,
                :meth:`try_acquire`, or :meth:`acquire` (raw form). Identity is
                NOT verified — releasing a non-pool resource is undefined.

        Raises:
            PoolClosedError: pool was closed before this release. Resource is
                still ``on_destroy``'d best-effort.

        Example:
            >>> # resource = await pool.acquire_resource()
            >>> # try:
            >>> #     ...
            >>> # finally:
            >>> #     await pool.release(resource)

        [traces-to: TPRD-§5.2-release]
        [stable-since: v1.0.0]
        """
        if self._closed:
            await self._destroy_resource_via_hook(resource)
            async with self._lock:
                if self._in_use > 0:
                    self._in_use -= 1
                if self._created > 0:
                    self._created -= 1
                # Wake the drainer (and any cancelled-on-aclose waiters).
                self._slot_available.notify_all()
            raise PoolClosedError(
                f"pool '{self._config.name}' is closed; resource destroyed",
            )

        if self._config.on_reset is not None:
            try:
                await self._reset_resource_via_hook(resource)
            except Exception:
                # Reset failed — destroy the resource and free the slot.
                await self._destroy_resource_via_hook(resource)
                async with self._lock:
                    if self._in_use > 0:
                        self._in_use -= 1
                    if self._created > 0:
                        self._created -= 1
                    self._slot_available.notify(n=1)
                return

        async with self._lock:
            self._idle.append(resource)
            if self._in_use > 0:
                self._in_use -= 1
            self._slot_available.notify(n=1)

    # ------------------------------------------------------------------ aclose

    # [constraint: wallclock <=100ms drain 1000 bench/bench_aclose.py::bench_aclose_drain_1000]
    async def aclose(self, *, timeout: float | None = None) -> None:  # noqa: ASYNC109 - timeout is the API contract per TPRD §5.2; canonical asyncio pattern
        """aclose drains the pool and destroys all resources. Idempotent.

        Behavior:
            1. Set ``_closed = True``. Subsequent acquire variants raise
               :class:`PoolClosedError` immediately.
            2. ``notify_all`` parked waiters; they re-check the predicate and
               raise :class:`PoolClosedError`.
            3. If ``timeout is None``: wait indefinitely for outstanding
               releases. If ``timeout > 0``: wait up to ``timeout``, then
               cancel outstanding tasks and gather them with
               ``return_exceptions=True``.
            4. Drain idle deque: invoke ``on_destroy`` on each.
            5. Set ``_close_event``.

        Args:
            timeout: Maximum seconds to wait for outstanding to drain.
                ``None`` = wait forever.

        Returns:
            None.

        Example:
            >>> # await pool.aclose(timeout=10.0)

        [traces-to: TPRD-§5.2-aclose]
        [stable-since: v1.0.0]
        """
        async with self._lock:
            if self._closed:
                # Idempotent: already closed.
                return
            self._closed = True
            self._slot_available.notify_all()

        # Wait for outstanding to drain (or cancel on timeout).
        if self._in_use > 0 or self._outstanding:
            wait_task: asyncio.Task[None] | None = None
            try:
                wait_task = asyncio.create_task(self._wait_for_drain())
                if timeout is not None:
                    try:
                        await asyncio.wait_for(asyncio.shield(wait_task), timeout=timeout)
                    except TimeoutError:
                        # Cancel still-outstanding tasks.
                        for task in list(self._outstanding):
                            if not task.done():
                                task.cancel()
                        if self._outstanding:
                            await asyncio.gather(*self._outstanding, return_exceptions=True)
                        # Wait for any in-flight release()s to settle.
                        if not wait_task.done():
                            wait_task.cancel()
                            with contextlib.suppress(BaseException):
                                await wait_task
                else:
                    await wait_task
            except asyncio.CancelledError:
                # aclose itself was cancelled - clean up the inner waiter, then re-raise.
                if wait_task is not None and not wait_task.done():
                    wait_task.cancel()
                    with contextlib.suppress(BaseException):
                        await wait_task
                raise

        # Drain idle deque under the lock.
        async with self._lock:
            idle_snapshot = list(self._idle)
            self._idle.clear()

        for resource in idle_snapshot:
            await self._destroy_resource_via_hook(resource)
            async with self._lock:
                if self._created > 0:
                    self._created -= 1

        self._close_event.set()

    async def _wait_for_drain(self) -> None:
        """Helper: await until ``_in_use`` drops to 0 (used by :meth:`aclose`).

        [traces-to: TPRD-§5.2-aclose]
        """
        async with self._lock:
            while self._in_use > 0:
                await self._slot_available.wait()

    # ------------------------------------------------------------------ stats

    def stats(self) -> PoolStats:
        """stats returns a frozen snapshot of pool state. Sync, no I/O.

        Returns:
            :class:`PoolStats` — frozen + slotted dataclass.

        Example:
            >>> # snapshot = pool.stats()
            >>> # snapshot.idle, snapshot.in_use, snapshot.waiting

        [traces-to: TPRD-§5.2-stats]
        [stable-since: v1.0.0]
        """
        return PoolStats(
            created=self._created,
            in_use=self._in_use,
            idle=len(self._idle),
            waiting=self._waiting,
            closed=self._closed,
        )

    # ------------------------------------------------------------------ async ctx mgr

    async def __aenter__(self) -> Pool[T]:
        """__aenter__ supports ``async with Pool(config) as pool:``. Returns self.

        [traces-to: TPRD-§5.1-Pool]
        """
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """__aexit__ delegates to :meth:`aclose` with no timeout.

        [traces-to: TPRD-§5.1-Pool]
        """
        await self.aclose()

    # ------------------------------------------------------------------ engine

    # [constraint: complexity O(1) amortized acquire bench/bench_scaling.py::bench_acquire_release_cycle_sweep]  # noqa: E501
    async def _acquire_with_timeout(self, timeout: float | None) -> T:  # noqa: ASYNC109 - timeout is the API contract per TPRD §5.2; canonical asyncio pattern
        """Shared acquire engine; honors timeout, cancellation rollback, hook dispatch.

        See ``algorithm.md §3`` and ``concurrency-model.md §3`` for the full
        cancellation-correctness proof.

        [traces-to: TPRD-§5.2-acquire]
        """
        if self._closed:
            raise PoolClosedError(f"pool '{self._config.name}' is closed")

        timeout_ctx: Any = asyncio.timeout(timeout) if timeout is not None else nullcontext()
        async with timeout_ctx:
            reserved_create = False
            async with self._lock:
                self._waiting += 1
                try:
                    await self._slot_available.wait_for(
                        lambda: (
                            bool(self._idle)
                            or self._created < self._config.max_size
                            or self._closed
                        ),
                    )
                    if self._closed:
                        raise PoolClosedError(
                            f"pool '{self._config.name}' is closed",
                        )

                    # Fast path: idle slot.
                    if self._idle:
                        resource = self._idle.pop()
                        self._in_use += 1
                        self._track_outstanding()
                        return resource

                    # Slow path: reserve a creation slot under the lock; create outside.
                    self._created += 1
                    reserved_create = True
                finally:
                    self._waiting -= 1
            # Lock dropped; on_create runs without holding it.

            try:
                resource = await self._create_resource_via_hook()
            except BaseException:
                # Roll back the reservation on ANY exception (CancelledError too).
                if reserved_create:
                    async with self._lock:
                        self._created -= 1
                        self._slot_available.notify(n=1)
                raise

            async with self._lock:
                self._in_use += 1
                self._track_outstanding()
            return resource

    def _track_outstanding(self) -> None:
        """Add the current task to ``_outstanding`` with auto-cleanup on done.

        [traces-to: TPRD-§concurrency-model-§4]
        """
        current = asyncio.current_task()
        if current is None or current in self._outstanding:
            return
        self._outstanding.add(current)
        current.add_done_callback(self._outstanding.discard)

    # [constraint: hot-path G109 _create_resource_via_hook bench/bench_acquire.py::bench_acquire_happy_path]  # noqa: E501
    async def _create_resource_via_hook(self) -> T:
        """Invoke ``on_create``; await if async; wrap user exceptions.

        [traces-to: TPRD-§7-ResourceCreationError]
        """
        try:
            if self._on_create_is_async:
                # Hook is async - call returns Awaitable[T].
                return await self._config.on_create()  # type: ignore[no-any-return,misc]
            # Hook is sync - call returns T directly.
            return self._config.on_create()  # type: ignore[return-value]
        except ResourceCreationError:
            raise
        except asyncio.CancelledError:
            raise
        except Exception as user_exc:
            raise ResourceCreationError(
                f"on_create failed in pool '{self._config.name}'",
            ) from user_exc

    async def _reset_resource_via_hook(self, resource: T) -> None:
        """Invoke ``on_reset``; await if async. Caller (release) handles raises.

        [traces-to: TPRD-§5.2-release]
        """
        on_reset = self._config.on_reset
        if on_reset is None:
            return
        if self._on_reset_is_async:
            await on_reset(resource)  # type: ignore[misc]
        else:
            on_reset(resource)

    async def _destroy_resource_via_hook(self, resource: T) -> None:
        """Best-effort destroy; raises are caught + logged at WARN.

        [traces-to: TPRD-§5.2-aclose]
        """
        on_destroy = self._config.on_destroy
        if on_destroy is None:
            return
        try:
            if self._on_destroy_is_async:
                await on_destroy(resource)  # type: ignore[misc]
            else:
                on_destroy(resource)
        except Exception:
            _LOG.warning(
                "on_destroy raised in pool '%s'; resource dropped",
                self._config.name,
                exc_info=True,
            )

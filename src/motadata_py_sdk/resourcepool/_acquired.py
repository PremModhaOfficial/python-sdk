"""AcquiredResource — async context manager yielded by Pool.acquire().

The instance is single-use: re-entering after :meth:`__aexit__` raises
:class:`RuntimeError`. This guards against the common bug of reusing the
context-manager object across two async-with blocks.

[traces-to: TPRD-5.3-AcquiredResource]
"""

from __future__ import annotations

from types import TracebackType
from typing import TYPE_CHECKING, Generic, TypeVar

if TYPE_CHECKING:
    from motadata_py_sdk.resourcepool._pool import Pool

T = TypeVar("T")


class AcquiredResource(Generic[T]):
    """Async context manager yielded by :meth:`Pool.acquire`.

    Construction is internal — callers obtain instances via :meth:`Pool.acquire`
    and consume them with ``async with``::

        async with pool.acquire(timeout=5.0) as resource:
            await use(resource)

    The matched :meth:`__aexit__` releases the resource even if the caller's
    body raised. Single-use: after :meth:`__aexit__` returns, re-entering
    the same instance raises :class:`RuntimeError`.

    [traces-to: TPRD-5.3-AcquiredResource]
    """

    __slots__ = ("_pool", "_timeout", "_resource", "_state")

    # State machine: "fresh" → "entered" → "exited"
    _STATE_FRESH = "fresh"
    _STATE_ENTERED = "entered"
    _STATE_EXITED = "exited"

    def __init__(self, pool: Pool[T], timeout: float | None) -> None:
        # NOT a public constructor; users go through Pool.acquire().
        self._pool: Pool[T] = pool
        self._timeout: float | None = timeout
        self._resource: T | None = None
        self._state: str = self._STATE_FRESH

    async def __aenter__(self) -> T:
        """Park until a slot frees (or ``timeout`` elapses) and return the resource.

        Raises:
            RuntimeError: this AcquiredResource has already been entered.
            asyncio.TimeoutError: ``timeout`` elapsed while waiting for a slot.
            asyncio.CancelledError: awaiting task was cancelled.
            PoolClosedError: pool was closed while waiting.
            ResourceCreationError: ``on_create`` hook raised.

        [traces-to: TPRD-5.3-AcquiredResource]
        """
        if self._state != self._STATE_FRESH:
            raise RuntimeError(
                "AcquiredResource is single-use; cannot re-enter after exit",
            )
        # Delegate to the pool's async path for the actual await.
        self._resource = await self._pool.acquire_resource(timeout=self._timeout)
        self._state = self._STATE_ENTERED
        return self._resource

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Return the resource to the pool, even if the body raised."""
        if self._state != self._STATE_ENTERED:
            # Either never entered, or already exited. Make __aexit__ idempotent
            # to match Python's context-manager protocol expectations.
            return
        try:
            assert self._resource is not None
            await self._pool.release(self._resource)
        finally:
            self._resource = None
            self._state = self._STATE_EXITED


__all__ = ["AcquiredResource"]

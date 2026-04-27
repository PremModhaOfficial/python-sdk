"""AcquiredResource — async context manager returned by :meth:`Pool.acquire`.

[traces-to: TPRD-§5.3-AcquiredResource]
[stable-since: v1.0.0]
"""

from __future__ import annotations

from types import TracebackType
from typing import TYPE_CHECKING, Generic, TypeVar

if TYPE_CHECKING:
    from ._pool import Pool

T = TypeVar("T")


class AcquiredResource(Generic[T]):
    """AcquiredResource is the async context manager returned by :meth:`Pool.acquire`.

    Not user-constructed. Holds a back-reference to the pool, the timeout, and
    (post-``__aenter__``) the acquired resource. On ``__aexit__``, calls
    :meth:`Pool.release` regardless of whether the body raised.

    Cancellation:
        - If ``__aenter__`` is cancelled mid-acquire, the slot reservation is
          rolled back inside ``Pool._acquire_with_timeout``; ``CancelledError``
          re-raises. ``__aexit__`` is never called (the body never started).
        - If the body raises (including ``CancelledError``), ``__aexit__`` releases
          and lets the exception propagate. ``release()`` is awaited fully.

    Example:
        >>> import asyncio
        >>> from motadata_py_sdk.resourcepool import Pool, PoolConfig
        >>> async def demo() -> int:
        ...     async with Pool(PoolConfig[int](max_size=1, on_create=lambda: 9)) as p:
        ...         async with p.acquire(timeout=1.0) as r:
        ...             return r
        >>> asyncio.run(demo())
        9

    [traces-to: TPRD-§5.3-AcquiredResource]
    [stable-since: v1.0.0]
    """

    __slots__ = ("_pool", "_resource", "_timeout")

    def __init__(self, pool: Pool[T], *, timeout: float | None) -> None:
        """__init__ binds the back-reference and timeout. Not user-called.

        [traces-to: TPRD-§5.3-AcquiredResource]
        """
        self._pool: Pool[T] = pool
        self._timeout: float | None = timeout
        self._resource: T | None = None

    async def __aenter__(self) -> T:
        """__aenter__ acquires from the pool and stores the resource locally.

        Raises:
            asyncio.TimeoutError: ``timeout`` elapsed before a slot freed.
            asyncio.CancelledError: awaiting task was cancelled (slot rolled back).
            PoolClosedError: pool is closed.
            ResourceCreationError: ``on_create`` raised; user's exception in ``__cause__``.

        [traces-to: TPRD-§5.3-AcquiredResource]
        """
        self._resource = await self._pool._acquire_with_timeout(self._timeout)
        return self._resource

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """__aexit__ releases the resource back to the pool and awaits release.

        Body exception (if any) propagates after release completes. release()
        errors are NOT swallowed: if release raises (e.g. pool closed mid-body),
        the release error surfaces — matches Python's ``__exit__`` convention
        that explicit close errors take precedence.

        [traces-to: TPRD-§5.3-AcquiredResource]
        """
        if self._resource is not None:
            try:
                await self._pool.release(self._resource)
            finally:
                self._resource = None

"""PoolConfig — frozen + slotted Generic[T] config record for :class:`Pool`.

The hook callables stored here may be either sync (regular ``def``) or async
(``async def``); :class:`Pool` detects sync vs async once at ``__init__`` via
``inspect.iscoroutinefunction`` and caches a bool flag per hook.

[traces-to: TPRD-§5.1-PoolConfig]
[stable-since: v1.0.0]
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

T = TypeVar("T")

# Hook callable type aliases. Either sync or async is acceptable;
# Pool detects via inspect.iscoroutinefunction at __init__ time.
OnCreateHook = Callable[[], "T | Awaitable[T]"]
"""OnCreateHook is the factory invoked by Pool when a fresh resource is needed.

Either a sync callable returning ``T`` or an async callable returning ``T``.

[traces-to: TPRD-§5.1-PoolConfig]
"""

OnResetHook = Callable[["T"], "None | Awaitable[None]"]
"""OnResetHook is invoked on :meth:`Pool.release` before the resource re-enters
the idle list. Either sync or async. Raise to drop the resource.

[traces-to: TPRD-§5.1-PoolConfig]
"""

OnDestroyHook = Callable[["T"], "None | Awaitable[None]"]
"""OnDestroyHook is invoked when the pool drops a resource (close, reset
failure, on_create failure-after-reservation). Either sync or async. Raise is
caught and logged at WARN — best-effort destroy.

[traces-to: TPRD-§5.1-PoolConfig]
"""


@dataclass(frozen=True, slots=True)
class PoolConfig(Generic[T]):
    """PoolConfig is an immutable configuration record for a :class:`Pool` ``[T]``.

    All fields are bound at construction. Mutation post-construction raises
    :class:`dataclasses.FrozenInstanceError`. The hook callables are stored by
    reference; replacing them on a live Pool requires constructing a new Pool.

    Args:
        max_size: Maximum number of resources the pool may create. Must be > 0.
        on_create: Required factory invoked when the pool needs a new resource.
            Either a sync callable returning ``T`` or an async callable returning ``T``.
        on_reset: Optional callable invoked on ``release()`` before the resource
            re-enters the idle slot list. Either sync or async. If raising, the
            resource is destroyed and a fresh one is created on next acquire.
        on_destroy: Optional callable invoked when the pool drops a resource
            (close, reset failure, on_create failure-after-reservation). Either
            sync or async. Best-effort: a raise is caught and logged at WARN.
        name: Human-readable pool name for logs / future metrics. Default
            ``"resourcepool"``. Empty string is coerced to default at Pool ``__init__``.

    Example:
        >>> async def make_thing() -> dict[str, int]:
        ...     return {"counter": 0}
        >>> cfg = PoolConfig[dict[str, int]](
        ...     max_size=4,
        ...     on_create=make_thing,
        ...     name="thing-pool",
        ... )
        >>> cfg.max_size
        4
        >>> cfg.name
        'thing-pool'

    [traces-to: TPRD-§5.1-PoolConfig]
    [stable-since: v1.0.0]
    """

    max_size: int
    on_create: OnCreateHook[T]
    on_reset: OnResetHook[T] | None = None
    on_destroy: OnDestroyHook[T] | None = None
    name: str = "resourcepool"

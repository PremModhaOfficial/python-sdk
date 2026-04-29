"""PoolConfig — frozen+slotted dataclass holding the pool's construction parameters.

Per the ``python-sdk-config-pattern`` skill: the SDK uses a frozen dataclass
config rather than functional options, mirroring the Go pack's
``Config struct + New(cfg)`` convention. CV-001 applied: ``Callable`` is
imported from ``collections.abc`` (runtime-stable, PEP 585) rather than
``typing``.

[traces-to: TPRD-5.1-PoolConfig]
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

T = TypeVar("T")


@dataclass(frozen=True)
class PoolConfig(Generic[T]):
    """Immutable, frozen pool configuration.

    Construct once and pass to :class:`Pool`. The dataclass is ``frozen=True``
    (so ``__setattr__`` raises :class:`dataclasses.FrozenInstanceError`).
    ``slots`` is intentionally NOT used: ``@dataclass(slots=True)`` on a
    ``Generic[T]`` subclass is broken in CPython 3.11–3.13 (the generated
    ``__setattr__`` mis-resolves through ``typing.Generic`` and raises
    :class:`TypeError`). ``PoolConfig`` is constructed at most once per
    :class:`Pool`, so the per-instance ``__dict__`` overhead is irrelevant.
    :class:`PoolStats` (the hot-path snapshot dataclass) IS slotted because
    it is non-Generic and thus immune to the same interaction.

    Hook callables may be plain ``def`` or ``async def`` — :class:`Pool`
    detects with ``inspect.iscoroutinefunction`` and awaits as required.

    Attributes:
        max_size: Hard upper bound on resources lazily created by the pool.
            MUST be ``> 0`` (otherwise :class:`Pool.__init__` raises
            :class:`ConfigError`).
        on_create: Factory invoked the first time a slot is filled.
            Called synchronously OR awaited; both are supported.
        on_reset: Optional. Invoked on :meth:`Pool.release` before the
            resource is returned to the idle set. Failure → resource is
            destroyed via ``on_destroy`` and the slot is freed for the next
            acquirer (which creates a fresh resource).
        on_destroy: Optional. Invoked when a resource is permanently retired
            (on_reset failure, pool close, on_create failure cleanup).
            Failure is logged at ``WARN``; the slot is still freed
            (best-effort destroy mirrors Go pool semantics).
        name: Human-readable identifier surfaced in log records and
            (future) OTel attributes. The empty string is coerced to
            ``"resourcepool"`` by :class:`Pool.__init__` (never raises
            on construction; PoolConfig keeps the user's literal value).

    Examples:
        >>> async def make_thing() -> int:
        ...     return 1
        >>> cfg = PoolConfig[int](max_size=4, on_create=make_thing)
        >>> cfg.max_size
        4
        >>> cfg.name
        'resourcepool'

    [traces-to: TPRD-5.1-PoolConfig]
    """

    max_size: int
    on_create: Callable[[], T] | Callable[[], Awaitable[T]]
    on_reset: Callable[[T], None] | Callable[[T], Awaitable[None]] | None = None
    on_destroy: Callable[[T], None] | Callable[[T], Awaitable[None]] | None = None
    name: str = "resourcepool"


__all__ = ["PoolConfig"]

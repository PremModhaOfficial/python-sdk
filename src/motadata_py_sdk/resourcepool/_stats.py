"""PoolStats — immutable snapshot returned by Pool.stats().

[traces-to: TPRD-5.3-PoolStats]
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class PoolStats:
    """Frozen point-in-time snapshot of pool state.

    Returned by :meth:`Pool.stats`. Produced by copying primitive counters
    under the pool's internal lock; never holds a reference to live state.

    Attributes:
        created: Total resources ever instantiated by ``on_create``
            (monotonic-non-decreasing for the pool's lifetime).
        in_use: Resources currently checked out (``acquired - released``).
        idle: Resources currently sitting in the pool, ready for
            ``acquire`` to return without invoking ``on_create``.
        waiting: Tasks currently parked inside ``acquire`` waiting for a
            slot to free; ``0`` whenever ``in_use < max_size``.
        closed: ``True`` after :meth:`Pool.aclose` has fully completed.

    Invariant (always holds): ``in_use + idle <= max_size`` and
    ``in_use <= created``.

    [traces-to: TPRD-5.3-PoolStats]
    """

    created: int
    in_use: int
    idle: int
    waiting: int
    closed: bool


__all__ = ["PoolStats"]

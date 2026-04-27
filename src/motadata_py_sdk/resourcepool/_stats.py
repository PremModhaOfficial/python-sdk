"""PoolStats — frozen + slotted snapshot of Pool[T] state.

[traces-to: TPRD-§5.3-PoolStats]
[stable-since: v1.0.0]
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class PoolStats:
    """PoolStats is a frozen snapshot of :class:`Pool` state.

    Snapshot semantics: counters are read sequentially, not atomically. A
    snapshot may be stale by one acquire/release relative to the live pool.
    Adequate for debug/observability; not a replacement for live counters in
    tight feedback loops.

    Attributes:
        created: Total resources ever created (lifetime counter, monotonic).
        in_use: Resources currently checked out (acquire'd, not yet released).
        idle: Resources sitting in the idle deque, ready for next acquire.
        waiting: Tasks parked in :meth:`Pool.acquire`, awaiting a free slot.
        closed: True if :meth:`Pool.aclose` has been called and completed.

    Invariants (eventually consistent):
        ``in_use + idle <= created``
        ``in_use + idle <= max_size`` (after pool fully warmed)

    Example:
        >>> snap = PoolStats(created=2, in_use=1, idle=1, waiting=0, closed=False)
        >>> snap.in_use + snap.idle <= snap.created
        True

    [traces-to: TPRD-§5.3-PoolStats]
    [stable-since: v1.0.0]
    """

    created: int
    in_use: int
    idle: int
    waiting: int
    closed: bool

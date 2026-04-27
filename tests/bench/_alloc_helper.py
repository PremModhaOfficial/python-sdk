"""Allocation accounting helper (T2-7 adapter for G104 / Python equivalent of b.ReportAllocs()).

Wraps a coroutine + a counter; runs it under tracemalloc to measure allocs/op.

[traces-to: TPRD-§10-allocs_per_op]
"""

from __future__ import annotations

import asyncio
import gc
import tracemalloc
from collections.abc import Awaitable, Callable
from typing import TypeVar

T = TypeVar("T")


def measure_allocs_per_op(
    coro_factory: Callable[[], Awaitable[T]],
    *,
    iterations: int = 1000,
    warmup: int = 100,
) -> dict[str, float]:
    """Measure heap allocations per iteration of an async coroutine.

    Strategy:
        1. Warm up the loop + caches with `warmup` runs.
        2. Force GC + start tracemalloc.
        3. Run `iterations` cycles, awaiting each.
        4. Snapshot peak + final allocations.
        5. Stop tracemalloc; return allocs/op = peak_blocks / iterations.

    Returns:
        dict with: ``allocs_per_op`` (peak block count / iterations),
        ``bytes_per_op`` (peak bytes / iterations), ``iterations``.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    loop = asyncio.new_event_loop()
    try:
        # Warm up.
        for _ in range(warmup):
            loop.run_until_complete(coro_factory())

        gc.collect()
        gc.disable()  # avoid GC-induced noise during the measurement window
        try:
            tracemalloc.start()
            try:
                snap_before = tracemalloc.take_snapshot()
                for _ in range(iterations):
                    loop.run_until_complete(coro_factory())
                snap_after = tracemalloc.take_snapshot()
                stats = snap_after.compare_to(snap_before, "lineno")
                total_blocks = sum(s.count_diff for s in stats)
                total_bytes = sum(s.size_diff for s in stats)
            finally:
                tracemalloc.stop()
        finally:
            gc.enable()
            gc.collect()
    finally:
        loop.close()

    return {
        "allocs_per_op": total_blocks / iterations,
        "bytes_per_op": total_bytes / iterations,
        "iterations": iterations,
    }

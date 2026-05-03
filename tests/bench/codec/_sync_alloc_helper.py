"""Sync allocation accounting helper for sync codec benches.

The async helper at `tests/bench/_alloc_helper.py` runs an awaitable per
iteration; the codec is pure-sync so this module mirrors that helper for
sync callables. Used by the codec bench files to measure allocs/op against
the perf-budget (G104 evidence).

[traces-to: TPRD-§4.3-perf-budget §10-allocs_per_op]
"""
from __future__ import annotations

import gc
import tracemalloc
from collections.abc import Callable
from typing import TypeVar

T = TypeVar("T")


def measure_allocs_per_op_sync(
    fn: Callable[[], T],
    *,
    iterations: int = 1000,
    warmup: int = 100,
) -> dict[str, float]:
    """Measure heap allocations per call of a sync callable.

    Strategy:
        1. Warm up.
        2. Force GC + start tracemalloc.
        3. Run `iterations` calls.
        4. Snapshot peak allocations.
        5. Stop tracemalloc; return allocs/op = total_blocks / iterations.

    Returns:
        dict with: ``allocs_per_op`` (block count diff / iterations),
        ``bytes_per_op`` (bytes diff / iterations), ``iterations``.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    for _ in range(warmup):
        fn()

    gc.collect()
    gc.disable()
    try:
        tracemalloc.start()
        try:
            snap_before = tracemalloc.take_snapshot()
            for _ in range(iterations):
                fn()
            snap_after = tracemalloc.take_snapshot()
            stats = snap_after.compare_to(snap_before, "lineno")
            total_blocks = sum(s.count_diff for s in stats)
            total_bytes = sum(s.size_diff for s in stats)
        finally:
            tracemalloc.stop()
    finally:
        gc.enable()
        gc.collect()

    return {
        "allocs_per_op": total_blocks / iterations,
        "bytes_per_op": total_bytes / iterations,
        "iterations": iterations,
    }


# A representative 10-field str-keyed map (perf-budget Section A row 1).
def make_10_field_str_map() -> dict[str, str]:
    """The canonical 10-field str-keyed map used across codec benches."""
    return {
        "field01": "value01",
        "field02": "value02",
        "field03": "value03",
        "field04": "value04",
        "field05": "value05",
        "field06": "value06",
        "field07": "value07",
        "field08": "value08",
        "field09": "value09",
        "field10": "value10",
    }

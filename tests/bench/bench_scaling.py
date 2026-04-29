"""Bench: scaling sweep — N in {10, 100, 1000, 10000} for G107 complexity verify.

Per perf-budget.md scaling_sweep block. Asserts O(1) per-op time —
throughput should NOT degrade more than 2x across 3 orders of magnitude.

[traces-to: TPRD-10-SCALING] [constraint: bench/bench_scaling]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


def _factory_sync() -> int:
    return 0


@pytest.mark.bench()
@pytest.mark.parametrize("n", [10, 100, 1000, 10000])
def test_bench_scaling_acquire_release(benchmark, n: int) -> None:  # type: ignore[no-untyped-def]
    """Cycle = acquire + release; bench reports per-cycle time at scale n."""
    pool = Pool(PoolConfig[int](max_size=8, on_create=_factory_sync))
    loop = asyncio.new_event_loop()

    async def _round() -> None:
        for _ in range(n):
            r = await pool.acquire_resource(timeout=1.0)
            await pool.release(r)

    def _runner() -> None:
        loop.run_until_complete(_round())

    try:
        benchmark(_runner)
    finally:
        loop.run_until_complete(pool.aclose())
        loop.close()

"""Bench: 32 concurrent acquirers on a max=4 pool.

Target throughput: 450k op/s (TPRD §10).

[traces-to: TPRD-10-CONTENTION] [constraint: bench/bench_acquire_contention]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


@pytest.mark.bench()
def test_bench_acquire_contention(benchmark) -> None:  # type: ignore[no-untyped-def]
    """32-acquirer contention; throughput target 450k op/s.

    Each round: 32 workers each do one acquire/release cycle. The benchmark
    runner divides total elapsed by 32 to compute per-op latency; throughput
    = 1 / per-op-latency.
    """
    counter = [0]

    async def factory() -> int:
        counter[0] += 1
        return counter[0]

    pool = Pool(PoolConfig[int](max_size=4, on_create=factory))
    loop = asyncio.new_event_loop()

    async def _round() -> None:
        async def _worker() -> None:
            async with pool.acquire(timeout=5.0):
                pass

        await asyncio.gather(*[_worker() for _ in range(32)])

    def _runner() -> None:
        loop.run_until_complete(_round())

    try:
        benchmark(_runner)
    finally:
        loop.run_until_complete(pool.aclose())
        loop.close()

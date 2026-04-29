"""Bench: Pool.aclose drain at N=1000.

[traces-to: TPRD-10-PERF] [constraint: bench/bench_aclose_drain_1000]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


@pytest.mark.bench
def test_bench_aclose_drain_1000(benchmark) -> None:  # type: ignore[no-untyped-def]
    """One-shot lifecycle bench. Budget: p50 100ms, heap 64KiB/call."""
    counter = [0]

    async def factory() -> int:
        counter[0] += 1
        return counter[0]

    def _scenario() -> None:
        loop = asyncio.new_event_loop()
        try:
            pool = Pool(PoolConfig[int](max_size=1000, on_create=factory))
            handles = loop.run_until_complete(
                asyncio.gather(*[pool.acquire_resource() for _ in range(1000)])
            )
            loop.run_until_complete(
                asyncio.gather(*[pool.release(h) for h in handles])
            )
            loop.run_until_complete(pool.aclose())
        finally:
            loop.close()

    benchmark(_scenario)

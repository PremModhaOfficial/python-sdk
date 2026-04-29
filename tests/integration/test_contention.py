"""Integration: contention scenario — TPRD §10 ≥450k op/s ceiling check.

Functional correctness only; throughput numbers are verified by bench.

[traces-to: TPRD-10-CONTENTION] [traces-to: TPRD-15-Q4]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


@pytest.mark.integration()
async def test_32_acquirers_max4_no_deadlock() -> None:
    counter = [0]
    completions = [0]

    async def factory() -> int:
        counter[0] += 1
        return counter[0]

    cfg = PoolConfig[int](max_size=4, on_create=factory)
    async with Pool(cfg) as pool:

        async def _worker(_idx: int) -> None:
            async with pool.acquire(timeout=10.0) as _r:
                # tiny workload
                await asyncio.sleep(0.001)
            completions[0] += 1

        await asyncio.gather(*[_worker(i) for i in range(32)])

    assert completions[0] == 32
    # At most max_size=4 distinct resources should ever exist.
    assert counter[0] <= 4


@pytest.mark.integration()
async def test_high_repetition_no_state_corruption() -> None:
    counter = [0]

    async def factory() -> int:
        counter[0] += 1
        return counter[0]

    cfg = PoolConfig[int](max_size=8, on_create=factory)
    async with Pool(cfg) as pool:

        async def _worker() -> None:
            for _ in range(100):
                async with pool.acquire(timeout=5.0):
                    pass

        await asyncio.gather(*[_worker() for _ in range(16)])
        s = pool.stats()
        assert s.in_use == 0
        assert s.idle == s.created
        assert s.created <= 8

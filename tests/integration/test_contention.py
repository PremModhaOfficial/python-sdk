"""Integration: heavy contention scenarios (TPRD §11.2).

100 acquirers + max_size=10; assert no slot leaks, no hung tasks, completes
in bounded time.

[traces-to: TPRD-§11.2-Integration]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


@pytest.mark.asyncio
async def test_100_acquirers_max10_completes_no_leaks(
    assert_no_leaked_tasks: None,
) -> None:
    """100 acquirers competing for max_size=10 all complete; no leaked state.

    [traces-to: TPRD-§11.2-Integration]
    """
    counter = {"n": 0}

    def make() -> int:
        counter["n"] += 1
        return counter["n"]

    completed = 0
    async with Pool(PoolConfig[int](max_size=10, on_create=make)) as pool:

        async def worker() -> None:
            nonlocal completed
            async with pool.acquire(timeout=10.0):
                await asyncio.sleep(0.001)  # simulated work
                completed += 1

        async with asyncio.TaskGroup() as tg:
            for _ in range(100):
                tg.create_task(worker())

        snap = pool.stats()
        assert completed == 100
        assert snap.created <= 10
        assert snap.in_use == 0
        assert snap.waiting == 0


@pytest.mark.asyncio
async def test_acquire_resource_handoff_across_tasks(
    assert_no_leaked_tasks: None,
) -> None:
    """A resource acquired in one task can be released in another.

    [traces-to: TPRD-§5.2-acquire_resource]
    """
    pool = Pool(PoolConfig[int](max_size=2, on_create=lambda: 7))
    try:
        # Producer acquires; consumer releases.
        queue: asyncio.Queue[int] = asyncio.Queue(maxsize=4)

        async def producer() -> None:
            for _ in range(4):
                r = await pool.acquire_resource(timeout=5.0)
                await queue.put(r)

        async def consumer() -> None:
            for _ in range(4):
                r = await queue.get()
                await asyncio.sleep(0.001)
                await pool.release(r)

        async with asyncio.TaskGroup() as tg:
            tg.create_task(producer())
            tg.create_task(consumer())

        snap = pool.stats()
        assert snap.in_use == 0
        assert snap.idle <= snap.created
    finally:
        await pool.aclose()

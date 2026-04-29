"""Leak hunter: aclose-idempotency must NOT spawn or leak asyncio tasks.

Uses asyncio_task_tracker fixture from conftest.py.

[traces-to: TPRD-14-LEAK-CHECK]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


@pytest.mark.leak
async def test_aclose_idempotent_no_leak(asyncio_task_tracker: None) -> None:  # noqa: ARG001
    async def factory() -> int:
        return 1

    pool = Pool(PoolConfig[int](max_size=4, on_create=factory))
    r = await pool.acquire_resource()
    await pool.release(r)
    await pool.aclose()
    # Second aclose must be a no-op AND must not spawn a task.
    await pool.aclose()


@pytest.mark.leak
async def test_acquire_release_cycle_no_leak(asyncio_task_tracker: None) -> None:  # noqa: ARG001
    async def factory() -> int:
        return 1

    async with Pool(PoolConfig[int](max_size=2, on_create=factory)) as pool:
        for _ in range(50):
            async with pool.acquire(timeout=1.0):
                pass


@pytest.mark.leak
async def test_cancellation_no_leak(asyncio_task_tracker: None) -> None:  # noqa: ARG001
    async def factory() -> int:
        return 1

    async with Pool(PoolConfig[int](max_size=1, on_create=factory)) as pool:
        held = await pool.acquire_resource()
        task = asyncio.create_task(pool.acquire_resource(timeout=10.0))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await pool.release(held)

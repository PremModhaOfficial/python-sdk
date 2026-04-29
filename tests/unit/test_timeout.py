"""Unit: timeout semantics on acquire / acquire_resource.

[traces-to: TPRD-5.2-acquire] [traces-to: TPRD-5.2-acquire_resource]
"""

from __future__ import annotations

import asyncio
import time

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


def _pool_at_capacity() -> tuple[Pool[int], int]:
    counter = [0]

    async def factory() -> int:
        counter[0] += 1
        return counter[0]

    pool = Pool(PoolConfig[int](max_size=1, on_create=factory))
    return pool, counter[0]


async def test_zero_timeout_is_non_blocking() -> None:
    """timeout=0.0 must raise TimeoutError immediately when no slot is free."""
    pool, _ = _pool_at_capacity()
    held = await pool.acquire_resource()

    started = time.monotonic()
    with pytest.raises(asyncio.TimeoutError):
        await pool.acquire_resource(timeout=0.0)
    elapsed = time.monotonic() - started
    assert elapsed < 0.1  # generous; should be ~µs

    await pool.release(held)
    await pool.aclose()


async def test_positive_timeout_elapsed_raises() -> None:
    """A positive timeout that elapses without a release raises TimeoutError."""
    pool, _ = _pool_at_capacity()
    held = await pool.acquire_resource()

    started = time.monotonic()
    with pytest.raises(asyncio.TimeoutError):
        await pool.acquire_resource(timeout=0.1)
    elapsed = time.monotonic() - started
    assert 0.05 <= elapsed <= 0.5  # within rough event-loop precision

    await pool.release(held)
    await pool.aclose()


async def test_none_timeout_waits_indefinitely_until_release() -> None:
    """timeout=None blocks until a slot is freed, no matter how long."""
    pool, _ = _pool_at_capacity()
    held = await pool.acquire_resource()

    waiter_done = asyncio.Event()

    async def _waiter() -> None:
        r = await pool.acquire_resource(timeout=None)
        waiter_done.set()
        await pool.release(r)

    task = asyncio.create_task(_waiter())
    await asyncio.sleep(0.05)
    assert not waiter_done.is_set()

    await pool.release(held)
    await asyncio.wait_for(waiter_done.wait(), timeout=1.0)
    await task
    await pool.aclose()

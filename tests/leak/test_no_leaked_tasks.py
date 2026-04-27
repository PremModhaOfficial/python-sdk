"""Leak harness (TPRD §11.4) — every Pool method through the fixture.

Asyncio analog of goleak.VerifyTestMain. Each test exercises one Pool method
under the assert_no_leaked_tasks fixture; failure means an asyncio.Task was
left running after the test body returned.

[traces-to: TPRD-§11.4-leak-detection]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolClosedError, PoolConfig


@pytest.mark.asyncio
async def test_acquire_release_no_leak(assert_no_leaked_tasks: None) -> None:
    """Happy-path acquire+release leaves no leaked task.

    [traces-to: TPRD-§11.4-leak-detection]
    """
    async with Pool(PoolConfig[int](max_size=2, on_create=lambda: 1)) as pool, pool.acquire():
        pass


@pytest.mark.asyncio
async def test_cancellation_no_leak(assert_no_leaked_tasks: None) -> None:
    """Cancelled-mid-wait acquire leaves no leaked task.

    [traces-to: TPRD-§11.4-leak-detection]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    try:
        held = await pool.acquire_resource()
        waiter = asyncio.create_task(pool.acquire_resource())
        await asyncio.sleep(0.01)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        await pool.release(held)
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_timeout_no_leak(assert_no_leaked_tasks: None) -> None:
    """Timed-out acquire leaves no leaked task.

    [traces-to: TPRD-§11.4-leak-detection]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    try:
        held = await pool.acquire_resource()
        with pytest.raises((TimeoutError, asyncio.TimeoutError)):
            await pool.acquire_resource(timeout=0.01)
        await pool.release(held)
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_aclose_no_leak(assert_no_leaked_tasks: None) -> None:
    """Plain aclose leaves no leaked task.

    [traces-to: TPRD-§11.4-leak-detection]
    """
    pool = Pool(PoolConfig[int](max_size=2, on_create=lambda: 1))
    r = await pool.acquire_resource()
    await pool.release(r)
    await pool.aclose()


@pytest.mark.asyncio
async def test_aclose_with_outstanding_no_leak(assert_no_leaked_tasks: None) -> None:
    """aclose-with-timeout cancelling an outstanding task leaves no leaked task.

    [traces-to: TPRD-§11.4-leak-detection]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    hog_started = asyncio.Event()

    async def hog() -> None:
        try:
            await pool.acquire_resource()
            hog_started.set()
            await asyncio.sleep(10)
        except (asyncio.CancelledError, PoolClosedError):
            return

    hog_task = asyncio.create_task(hog())
    await asyncio.wait_for(hog_started.wait(), timeout=2.0)
    await pool.aclose(timeout=0.1)
    # Wait for hog to actually finish (cancelled or otherwise).
    if not hog_task.done():
        hog_task.cancel()
    await asyncio.gather(hog_task, return_exceptions=True)

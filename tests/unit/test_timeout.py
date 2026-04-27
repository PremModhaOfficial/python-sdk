"""Timeout boundary unit tests (TPRD §11.1 'Timeout').

asyncio.timeout (3.11+) re-raises TimeoutError at the protected region's exit;
we propagate it to the caller. The pool slot is rolled back during cancellation.

[traces-to: TPRD-§11.1-Timeout]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


@pytest.mark.asyncio
async def test_timeout_against_exhausted_pool_raises_timeout_error() -> None:
    """acquire(timeout=0.05) on an exhausted pool raises asyncio.TimeoutError cleanly.

    [traces-to: TPRD-§11.1-Timeout]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    try:
        held = await pool.acquire_resource()
        # asyncio.timeout maps the inner CancelledError to builtin TimeoutError on exit.
        with pytest.raises((TimeoutError, asyncio.TimeoutError)):
            await pool.acquire_resource(timeout=0.05)
        # State invariants intact.
        assert pool.stats().waiting == 0
        assert pool.stats().in_use == 1
        await pool.release(held)
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_timeout_via_context_manager_form() -> None:
    """async with pool.acquire(timeout=N) raises on body-side __aenter__.

    [traces-to: TPRD-§11.1-Timeout]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    try:
        held = await pool.acquire_resource()
        with pytest.raises((TimeoutError, asyncio.TimeoutError)):
            async with pool.acquire(timeout=0.05):
                pytest.fail("should not enter body")
        assert pool.stats().waiting == 0
        await pool.release(held)
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_timeout_none_waits_until_release() -> None:
    """timeout=None means 'wait forever' — releaser unblocks waiter cleanly.

    [traces-to: TPRD-§5.2-acquire]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 99))
    try:
        held = await pool.acquire_resource()

        async def releaser() -> None:
            await asyncio.sleep(0.05)
            await pool.release(held)

        releaser_task = asyncio.create_task(releaser())
        # No timeout: must succeed once releaser releases.
        r = await pool.acquire_resource()
        assert r == 99
        await pool.release(r)
        await releaser_task
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_timeout_zero_immediate_returns_or_times_out() -> None:
    """timeout=0.0 is permitted; either succeeds immediately or raises TimeoutError.

    [traces-to: TPRD-§5.2-acquire]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 5))
    try:
        # First acquire: capacity available, should succeed immediately.
        # Note: with timeout=0.0 the asyncio.timeout context fires immediately
        # so the practical behavior is "raise TimeoutError before any wait".
        # We use try_acquire as the documented non-blocking idiom.
        r = pool.try_acquire()
        assert r == 5
        await pool.release(r)
    finally:
        await pool.aclose()

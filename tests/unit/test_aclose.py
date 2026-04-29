"""Unit: Pool.aclose lifecycle.

[traces-to: TPRD-5.2-aclose] [traces-to: TPRD-15-Q3]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolClosedError, PoolConfig


def _make_pool(max_size: int = 4) -> tuple[Pool[int], list[int]]:
    counter = [0]
    destroyed: list[int] = []

    async def factory() -> int:
        counter[0] += 1
        return counter[0]

    async def on_destroy(x: int) -> None:
        destroyed.append(x)

    cfg = PoolConfig[int](max_size=max_size, on_create=factory, on_destroy=on_destroy)
    return Pool(cfg), destroyed


async def test_aclose_idempotent() -> None:
    pool, _ = _make_pool()
    await pool.aclose()
    # Second call is a no-op; must NOT raise.
    await pool.aclose()
    assert pool.stats().closed is True


async def test_aclose_drains_idle_invokes_destroy() -> None:
    pool, destroyed = _make_pool()
    a = await pool.acquire_resource()
    b = await pool.acquire_resource()
    await pool.release(a)
    await pool.release(b)
    assert pool.stats().idle == 2

    await pool.aclose()
    # Both idle resources should have been destroyed.
    assert sorted(destroyed) == [1, 2]
    s = pool.stats()
    assert s.idle == 0
    assert s.closed is True


async def test_aclose_wakes_parked_acquirers_with_pool_closed() -> None:
    pool, _ = _make_pool(max_size=1)
    held = await pool.acquire_resource()

    async def _parked() -> None:
        with pytest.raises(PoolClosedError):
            await pool.acquire_resource(timeout=5.0)

    task = asyncio.create_task(_parked())
    await asyncio.sleep(0.05)
    assert pool.stats().waiting == 1

    # Close while another task is parked. timeout=0 means we don't wait for
    # `held` to be released — we just transition to closed and notify.
    close_task = asyncio.create_task(pool.aclose(timeout=0.0))
    await task  # parked acquirer wakes with PoolClosedError
    await close_task

    # held is still in the caller's hand; release on a closed pool destroys it.
    await pool.release(held)


async def test_aclose_with_timeout_drains_in_use() -> None:
    pool, destroyed = _make_pool(max_size=2)
    a = await pool.acquire_resource()
    b = await pool.acquire_resource()

    async def _release_a() -> None:
        await asyncio.sleep(0.05)
        await pool.release(a)

    async def _release_b() -> None:
        await asyncio.sleep(0.10)
        await pool.release(b)

    # Hold strong references so create_task return values are not GC'd
    # before the task runs (RUF006 / asyncio guidance).
    tasks = [
        asyncio.create_task(_release_a()),
        asyncio.create_task(_release_b()),
    ]

    await pool.aclose(timeout=2.0)
    # Both should have been destroyed during close.
    assert sorted(destroyed) == [1, 2]
    # Tasks should have completed (await for cleanup).
    await asyncio.gather(*tasks)


async def test_post_close_acquire_raises() -> None:
    pool, _ = _make_pool()
    await pool.aclose()
    with pytest.raises(PoolClosedError):
        await pool.acquire_resource()
    with pytest.raises(PoolClosedError):
        async with pool.acquire():
            pass


async def test_pool_async_context_manager_closes_on_exit() -> None:
    pool, destroyed = _make_pool()
    async with pool as p:
        assert p is pool
        r = await pool.acquire_resource()
        await pool.release(r)
    assert pool.stats().closed is True
    assert destroyed == [1]

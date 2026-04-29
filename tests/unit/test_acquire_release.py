"""Unit: acquire / acquire_resource / try_acquire / release happy paths.

[traces-to: TPRD-5.2-acquire] [traces-to: TPRD-5.2-acquire_resource]
[traces-to: TPRD-5.2-try_acquire] [traces-to: TPRD-5.2-release]
[traces-to: TPRD-5.3-AcquiredResource]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import (
    AcquiredResource,
    ConfigError,
    Pool,
    PoolClosedError,
    PoolConfig,
    PoolEmptyError,
)


def _make_sync_pool(max_size: int = 4) -> Pool[int]:
    counter = [0]

    def factory() -> int:
        counter[0] += 1
        return counter[0]

    return Pool(PoolConfig[int](max_size=max_size, on_create=factory))


def _make_async_pool(max_size: int = 4) -> Pool[int]:
    counter = [0]

    async def factory() -> int:
        counter[0] += 1
        return counter[0]

    return Pool(PoolConfig[int](max_size=max_size, on_create=factory))


class TestAcquireResource:
    async def test_first_acquire_creates(self) -> None:
        pool = _make_async_pool()
        r = await pool.acquire_resource()
        assert r == 1
        s = pool.stats()
        assert s.created == 1
        assert s.in_use == 1
        assert s.idle == 0
        await pool.release(r)
        await pool.aclose()

    async def test_release_makes_idle(self) -> None:
        pool = _make_async_pool()
        r = await pool.acquire_resource()
        await pool.release(r)
        s = pool.stats()
        assert s.in_use == 0
        assert s.idle == 1
        await pool.aclose()

    async def test_re_acquire_reuses_idle(self) -> None:
        pool = _make_async_pool()
        r1 = await pool.acquire_resource()
        await pool.release(r1)
        r2 = await pool.acquire_resource()
        assert r1 == r2  # LIFO reuse
        await pool.release(r2)
        await pool.aclose()

    async def test_at_capacity_blocks_until_release(self) -> None:
        pool = _make_async_pool(max_size=1)
        r1 = await pool.acquire_resource()

        async def _waiter() -> int:
            return await pool.acquire_resource(timeout=2.0)

        wait_task = asyncio.create_task(_waiter())
        await asyncio.sleep(0.05)  # let waiter park
        assert pool.stats().waiting == 1

        await pool.release(r1)
        r2 = await wait_task
        assert r2 == 1  # same resource
        await pool.release(r2)
        await pool.aclose()

    async def test_acquire_after_close_raises(self) -> None:
        pool = _make_async_pool()
        await pool.aclose()
        with pytest.raises(PoolClosedError):
            await pool.acquire_resource()


class TestAcquireContextManager:
    async def test_acquire_returns_context_manager(self) -> None:
        pool = _make_async_pool()
        cm = pool.acquire(timeout=1.0)
        assert isinstance(cm, AcquiredResource)
        # Note: cm has been allocated but NOT entered yet.
        async with cm as r:
            assert r == 1
            assert pool.stats().in_use == 1
        # __aexit__ must release.
        assert pool.stats().in_use == 0
        await pool.aclose()

    async def test_acquire_releases_on_body_exception(self) -> None:
        pool = _make_async_pool()

        class _BoomError(Exception):
            pass

        async def _body() -> None:
            async with pool.acquire(timeout=1.0) as r:
                assert r == 1
                raise _BoomError

        with pytest.raises(_BoomError):
            await _body()

        assert pool.stats().in_use == 0
        assert pool.stats().idle == 1
        await pool.aclose()

    async def test_acquired_resource_single_use(self) -> None:
        pool = _make_async_pool()
        cm = pool.acquire(timeout=1.0)
        async with cm:
            pass
        # Re-entering the same instance must raise RuntimeError per docstring.
        with pytest.raises(RuntimeError):
            async with cm:
                pass
        await pool.aclose()


class TestTryAcquire:
    def test_first_try_acquire_creates(self) -> None:
        pool = _make_sync_pool()
        r = pool.try_acquire()
        assert r == 1
        assert pool.stats().in_use == 1

    def test_try_acquire_when_full_raises(self) -> None:
        pool = _make_sync_pool(max_size=1)
        _ = pool.try_acquire()
        with pytest.raises(PoolEmptyError):
            pool.try_acquire()

    def test_try_acquire_async_hook_raises_config_error(self) -> None:
        pool = _make_async_pool()
        with pytest.raises(ConfigError):
            pool.try_acquire()

    async def test_try_acquire_after_close_raises(self) -> None:
        pool = _make_sync_pool()
        await pool.aclose()
        with pytest.raises(PoolClosedError):
            pool.try_acquire()


class TestRelease:
    async def test_double_release_raises_runtime_error(self) -> None:
        pool = _make_async_pool()
        r = await pool.acquire_resource()
        await pool.release(r)
        with pytest.raises(RuntimeError):
            await pool.release(r)
        await pool.aclose()

    async def test_release_after_close_destroys_best_effort(self) -> None:
        destroyed: list[int] = []

        async def factory() -> int:
            return 7

        async def on_destroy(x: int) -> None:
            destroyed.append(x)

        cfg = PoolConfig[int](max_size=1, on_create=factory, on_destroy=on_destroy)
        pool = Pool(cfg)
        r = await pool.acquire_resource()
        await pool.aclose(timeout=0.0)  # close while held
        # release on a closed pool should still destroy (best-effort) and not raise PoolClosedError
        # (per design: destroy + return; do not re-add).
        await pool.release(r)
        assert destroyed == [7]


class TestSyncOnCreate:
    async def test_async_acquire_with_sync_factory(self) -> None:
        pool = _make_sync_pool()
        r = await pool.acquire_resource()
        assert r == 1
        await pool.release(r)
        await pool.aclose()

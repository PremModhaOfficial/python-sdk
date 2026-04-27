"""Happy-path acquire/release unit tests (TPRD §11.1 'Happy path' + 'Contention').

Covers:
    - acquire returns the same resource on re-acquire (LIFO + on_reset call).
    - acquire_resource raw form.
    - try_acquire happy + PoolEmptyError.
    - 32 acquirers competing for max_size=4 all succeed in bounded time.

[traces-to: TPRD-§11.1-HappyPath]
[traces-to: TPRD-§11.1-Contention]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import (
    ConfigError,
    Pool,
    PoolConfig,
    PoolEmptyError,
)

# ---- happy path ----


@pytest.mark.asyncio
async def test_acquire_release_returns_same_resource_lifo() -> None:
    """LIFO: a single resource is reused across sequential acquire/release.

    [traces-to: TPRD-§5.2-acquire]
    """
    seen: list[int] = []
    counter = {"n": 0}

    def make() -> int:
        counter["n"] += 1
        return counter["n"]

    async with Pool(PoolConfig[int](max_size=2, on_create=make)) as pool:
        async with pool.acquire(timeout=1.0) as r:
            seen.append(r)
        async with pool.acquire(timeout=1.0) as r:
            seen.append(r)
        async with pool.acquire(timeout=1.0) as r:
            seen.append(r)
    # Only one resource should be created since each acquire returns the same one.
    assert seen == [1, 1, 1]


@pytest.mark.asyncio
async def test_acquire_resource_raw_form() -> None:
    """acquire_resource yields T directly; caller releases manually.

    [traces-to: TPRD-§5.2-acquire_resource]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 99))
    try:
        r = await pool.acquire_resource(timeout=1.0)
        assert r == 99
        assert pool.stats().in_use == 1
        await pool.release(r)
        assert pool.stats().in_use == 0
        assert pool.stats().idle == 1
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_on_reset_invoked_between_acquires() -> None:
    """on_reset fires on release before the resource re-enters idle.

    [traces-to: TPRD-§5.2-release]
    """
    reset_count = {"n": 0}

    def make() -> dict[str, int]:
        return {"v": 0}

    async def reset(_r: dict[str, int]) -> None:
        reset_count["n"] += 1

    cfg = PoolConfig[dict[str, int]](max_size=1, on_create=make, on_reset=reset)
    async with Pool(cfg) as pool:
        async with pool.acquire() as r:
            r["v"] = 10
        async with pool.acquire() as r:
            assert r["v"] == 10  # reset is policy-decided by user; we don't auto-clear.
    assert reset_count["n"] == 2  # one per release


@pytest.mark.asyncio
async def test_lazy_creation_up_to_max_size() -> None:
    """Resources are created lazily; created counter rises as needed.

    [traces-to: TPRD-§5.2-acquire]
    """
    counter = {"n": 0}

    def make() -> int:
        counter["n"] += 1
        return counter["n"]

    async with Pool(PoolConfig[int](max_size=3, on_create=make)) as pool:
        held: list[int] = []
        held.append(await pool.acquire_resource())
        held.append(await pool.acquire_resource())
        held.append(await pool.acquire_resource())
        assert pool.stats().created == 3
        assert pool.stats().in_use == 3
        for r in held:
            await pool.release(r)


# ---- try_acquire ----


@pytest.mark.asyncio
async def test_try_acquire_happy_path() -> None:
    """try_acquire returns immediately when capacity is available.

    [traces-to: TPRD-§5.2-try_acquire]
    """
    pool = Pool(PoolConfig[int](max_size=2, on_create=lambda: 7))
    try:
        r = pool.try_acquire()
        assert r == 7
        assert pool.stats().in_use == 1
        await pool.release(r)
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_try_acquire_raises_pool_empty_when_at_capacity() -> None:
    """try_acquire raises PoolEmptyError when no idle slot AND at capacity.

    [traces-to: TPRD-§5.2-try_acquire]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    try:
        held = pool.try_acquire()
        with pytest.raises(PoolEmptyError, match="capacity"):
            pool.try_acquire()
        await pool.release(held)
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_try_acquire_raises_config_error_with_async_on_create() -> None:
    """try_acquire raises ConfigError when on_create is async (cannot await).

    [traces-to: TPRD-§5.2-try_acquire]
    """

    async def acreate() -> int:
        return 1

    pool = Pool(PoolConfig[int](max_size=1, on_create=acreate))
    try:
        with pytest.raises(ConfigError, match="async"):
            pool.try_acquire()
    finally:
        await pool.aclose()


# ---- contention (32 acquirers, max_size=4) — TPRD §11.1 'Contention' ----


@pytest.mark.asyncio
async def test_32_acquirers_max4_all_complete() -> None:
    """32 acquirers on a max_size=4 pool all succeed within wallclock cap.

    [traces-to: TPRD-§11.1-Contention]
    """
    counter = {"n": 0}

    def make() -> int:
        counter["n"] += 1
        return counter["n"]

    async with Pool(PoolConfig[int](max_size=4, on_create=make)) as pool:
        results: list[int] = []
        lock = asyncio.Lock()

        async def worker() -> None:
            async with pool.acquire(timeout=5.0) as r:
                # Yield once to maximize interleaving.
                await asyncio.sleep(0)
                async with lock:
                    results.append(r)

        async with asyncio.TaskGroup() as tg:
            for _ in range(32):
                tg.create_task(worker())

        assert len(results) == 32
        # No more than max_size resources should ever be created.
        assert pool.stats().created <= 4
        assert pool.stats().in_use == 0
        assert pool.stats().waiting == 0


# ---- stats consistency ----


@pytest.mark.asyncio
async def test_stats_invariant_after_acquire_and_release() -> None:
    """stats.in_use + stats.idle <= stats.created always holds.

    [traces-to: TPRD-§5.2-stats]
    """
    pool = Pool(PoolConfig[int](max_size=4, on_create=lambda: 0))
    try:
        held = [await pool.acquire_resource() for _ in range(4)]
        snap = pool.stats()
        assert snap.in_use == 4
        assert snap.idle == 0
        assert snap.created == 4
        for r in held:
            await pool.release(r)
        snap2 = pool.stats()
        assert snap2.in_use == 0
        assert snap2.idle == 4
        assert snap2.created == 4
    finally:
        await pool.aclose()

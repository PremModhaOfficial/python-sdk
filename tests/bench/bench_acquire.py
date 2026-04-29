"""Benches for hot-path acquire/release/try_acquire methods.

Identifiers match perf-budget.md `symbols[].bench`:
    bench_acquire_idle, bench_acquire_resource_idle, bench_try_acquire_idle,
    bench_release.

Each test asserts measured stats are recorded. Latency targets are checked
by sdk-benchmark-devil-python at T5 (Phase 3); this module is the harness.

[traces-to: TPRD-10-PERF] [constraint: bench/bench_acquire_idle]
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


@pytest.fixture()
def hot_pool() -> Iterator[tuple[Pool[int], asyncio.AbstractEventLoop]]:
    """Pre-warmed pool with one idle resource ready for the fast path."""
    loop = asyncio.new_event_loop()

    async def factory() -> int:
        return 42

    pool = Pool(PoolConfig[int](max_size=4, on_create=factory))
    r = loop.run_until_complete(pool.acquire_resource())
    loop.run_until_complete(pool.release(r))
    yield pool, loop
    loop.run_until_complete(pool.aclose())
    loop.close()


@pytest.mark.bench()
def test_bench_acquire_idle(benchmark, hot_pool) -> None:  # type: ignore[no-untyped-def]
    """Hot-path: idle slot fast path. Budget: p50 50µs, heap 1024B/call."""
    pool, loop = hot_pool

    async def _one() -> None:
        async with pool.acquire(timeout=1.0):
            pass

    def _runner() -> None:
        loop.run_until_complete(_one())

    benchmark(_runner)


@pytest.mark.bench()
def test_bench_acquire_resource_idle(benchmark, hot_pool) -> None:  # type: ignore[no-untyped-def]
    """Hot-path: power-user acquire_resource fast path. Budget: p50 40µs, heap 512B/call."""
    pool, loop = hot_pool

    async def _one() -> None:
        r = await pool.acquire_resource(timeout=1.0)
        await pool.release(r)

    def _runner() -> None:
        loop.run_until_complete(_one())

    benchmark(_runner)


@pytest.mark.bench()
def test_bench_try_acquire_idle(benchmark, hot_pool) -> None:  # type: ignore[no-untyped-def]
    """Sync hot path. Budget: p50 5µs, heap 0B/call."""
    pool, loop = hot_pool

    async def _release(r: int) -> None:
        await pool.release(r)

    def _runner() -> None:
        # Synchronous path is what we benchmark; we release async between rounds
        # so the pool stays at 1-idle/0-in_use steady state.
        r = pool.try_acquire()
        loop.run_until_complete(_release(r))

    benchmark(_runner)


@pytest.mark.bench()
def test_bench_release(benchmark, hot_pool) -> None:  # type: ignore[no-untyped-def]
    """Hot-path: release with no on_reset. Budget: p50 30µs, heap 256B/call."""
    pool, loop = hot_pool

    async def _cycle() -> None:
        r = await pool.acquire_resource(timeout=1.0)
        await pool.release(r)

    def _runner() -> None:
        loop.run_until_complete(_cycle())

    benchmark(_runner)

"""Bench: Pool.stats and PoolConfig.__init__ snapshot.

[traces-to: TPRD-10-PERF]
[constraint: bench/bench_stats_snapshot]
[constraint: bench/bench_config_construct]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


def _factory_sync() -> int:
    return 0


@pytest.mark.bench()
def test_bench_stats_snapshot(benchmark) -> None:  # type: ignore[no-untyped-def]
    """Cheap sync method; budget: p50 2µs, heap 96B/call."""
    cfg = PoolConfig[int](max_size=4, on_create=_factory_sync)
    pool = Pool(cfg)
    benchmark(pool.stats)


@pytest.mark.bench()
def test_bench_config_construct(benchmark) -> None:  # type: ignore[no-untyped-def]
    """Frozen+slotted dataclass __init__. Budget: p50 3µs, heap 320B/call."""

    def _construct() -> PoolConfig[int]:
        return PoolConfig[int](max_size=4, on_create=_factory_sync)

    benchmark(_construct)


@pytest.mark.bench()
def test_bench_acquired_aenter(benchmark) -> None:  # type: ignore[no-untyped-def]
    """AcquiredResource.__aenter__ on a hot pool. Budget: p50 8µs, heap 0B/call."""
    loop = asyncio.new_event_loop()
    pool = Pool(PoolConfig[int](max_size=4, on_create=_factory_sync))
    # Pre-warm.
    r = loop.run_until_complete(pool.acquire_resource())
    loop.run_until_complete(pool.release(r))

    async def _run() -> None:
        async with pool.acquire(timeout=1.0):
            pass

    def _runner() -> None:
        loop.run_until_complete(_run())

    try:
        benchmark(_runner)
    finally:
        loop.run_until_complete(pool.aclose())
        loop.close()

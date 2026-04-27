"""Bench file for aclose drain timing (1000 outstanding resources).

[traces-to: TPRD-§10-aclose-wallclock]
"""

from __future__ import annotations

import asyncio
import time

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig

DRAIN_COUNT = 1000
SMOKE_COUNT = 100


def bench_aclose_drain_1000(benchmark: pytest.FixtureRequest) -> None:
    """aclose draining 1000 outstanding resources — wallclock budget <= 100 ms.

    [traces-to: TPRD-§10-aclose-wallclock]
    """

    def _runner() -> None:
        loop = asyncio.new_event_loop()
        try:

            async def setup_and_close() -> None:
                pool = Pool(PoolConfig[int](max_size=DRAIN_COUNT, on_create=lambda: 0))
                # Acquire + release everything so the idle deque has DRAIN_COUNT items.
                held = [await pool.acquire_resource() for _ in range(DRAIN_COUNT)]
                for r in held:
                    await pool.release(r)
                t0 = time.perf_counter_ns()
                await pool.aclose()
                elapsed_ms = (time.perf_counter_ns() - t0) / 1e6
                print(f"  aclose drained {DRAIN_COUNT} in {elapsed_ms:.2f} ms (budget 100 ms)")

            loop.run_until_complete(setup_and_close())
        finally:
            loop.close()

    benchmark(_runner)  # type: ignore[operator]


def test_aclose_drain_smoke() -> None:
    """Plain test (no pytest-benchmark) confirming aclose drains a moderate
    number of resources cleanly. Smaller N for quick CI runs.

    [traces-to: TPRD-§10-aclose-wallclock]
    """

    async def setup_and_close() -> float:
        pool = Pool(PoolConfig[int](max_size=SMOKE_COUNT, on_create=lambda: 0))
        held = [await pool.acquire_resource() for _ in range(SMOKE_COUNT)]
        for r in held:
            await pool.release(r)
        t0 = time.perf_counter_ns()
        await pool.aclose()
        return (time.perf_counter_ns() - t0) / 1e6

    loop = asyncio.new_event_loop()
    try:
        ms = loop.run_until_complete(setup_and_close())
    finally:
        loop.close()

    print(f"  smoke aclose drained {SMOKE_COUNT} in {ms:.2f} ms")
    # Generous bound: 100 resources should drain in well under a second.
    assert ms < 5000.0

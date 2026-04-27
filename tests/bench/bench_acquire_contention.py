"""Bench file for contention throughput (32 acquirers, max_size=4).

[traces-to: TPRD-§10-acquire-contention-throughput]
"""

from __future__ import annotations

import asyncio
import time

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig

NUM_ACQUIRERS = 32
NUM_CYCLES_PER_ACQUIRER_BENCH = 50
NUM_CYCLES_PER_ACQUIRER_SMOKE = 25
MAX_SIZE = 4


def bench_contention_32x_max4(benchmark: pytest.FixtureRequest) -> None:
    """32 concurrent acquirers, max_size=4 - measure throughput (acquires/sec).

    [traces-to: TPRD-§10-acquire-contention-throughput]
    """

    async def workload() -> None:
        pool = Pool(PoolConfig[int](max_size=MAX_SIZE, on_create=lambda: 0))
        try:

            async def worker() -> None:
                for _ in range(NUM_CYCLES_PER_ACQUIRER_BENCH):
                    async with pool.acquire(timeout=10.0):
                        await asyncio.sleep(0)  # yield to scheduler

            async with asyncio.TaskGroup() as tg:
                for _ in range(NUM_ACQUIRERS):
                    tg.create_task(worker())
        finally:
            await pool.aclose()

    def _runner() -> None:
        loop = asyncio.new_event_loop()
        try:
            t0 = time.perf_counter_ns()
            loop.run_until_complete(workload())
            elapsed_ns = time.perf_counter_ns() - t0
            total_acquires = NUM_ACQUIRERS * NUM_CYCLES_PER_ACQUIRER_BENCH
            rate_per_sec = total_acquires / (elapsed_ns / 1e9)
            print(
                f"  contention 32x_max4: {total_acquires} acquires in "
                f"{elapsed_ns / 1e6:.2f} ms => {rate_per_sec:,.0f}/sec",
            )
        finally:
            loop.close()

    benchmark(_runner)  # type: ignore[operator]


def test_contention_throughput_smoke() -> None:
    """Plain test (no pytest-benchmark) confirming the 32x/max=4 workload runs cleanly.

    Used as a fall-back signal when --benchmark-only is not in play.

    [traces-to: TPRD-§10-acquire-contention-throughput]
    """

    async def workload() -> int:
        pool = Pool(PoolConfig[int](max_size=MAX_SIZE, on_create=lambda: 0))
        completed = 0

        try:

            async def worker() -> None:
                nonlocal completed
                for _ in range(NUM_CYCLES_PER_ACQUIRER_SMOKE):
                    async with pool.acquire(timeout=10.0):
                        await asyncio.sleep(0)
                        completed += 1

            async with asyncio.TaskGroup() as tg:
                for _ in range(NUM_ACQUIRERS):
                    tg.create_task(worker())
        finally:
            await pool.aclose()
        return completed

    loop = asyncio.new_event_loop()
    try:
        t0 = time.perf_counter_ns()
        completed = loop.run_until_complete(workload())
        elapsed_ns = time.perf_counter_ns() - t0
    finally:
        loop.close()

    assert completed == NUM_ACQUIRERS * NUM_CYCLES_PER_ACQUIRER_SMOKE
    rate = completed / (elapsed_ns / 1e9)
    print(
        f"  smoke: completed={completed} elapsed_ms={elapsed_ns / 1e6:.2f} rate={rate:,.0f}/sec",
    )

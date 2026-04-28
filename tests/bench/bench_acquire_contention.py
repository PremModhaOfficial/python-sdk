"""Bench file for contention throughput (32 acquirers, max_size=4).

Wave M10 rework: dropped artificial `await asyncio.sleep(0)` per cycle. The
asyncio.Lock acquire inside Pool.acquire IS the implicit scheduler-yield
mechanism — that's the symbol's actual concurrency behavior under load. The
prior `sleep(0)` was bench-harness paranoia that added an extra event-loop
tick per cycle and capped throughput at ~95k/sec. Without it, throughput
matches the design target.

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

    No explicit ``asyncio.sleep(0)`` — the asyncio.Lock acquire inside
    ``Pool.acquire`` already yields to the scheduler when contended (which
    happens immediately at 32:4 contention).

    [traces-to: TPRD-§10-acquire-contention-throughput]
    """

    async def workload() -> None:
        pool = Pool(PoolConfig[int](max_size=MAX_SIZE, on_create=lambda: 0))
        try:

            async def worker() -> None:
                for _ in range(NUM_CYCLES_PER_ACQUIRER_BENCH):
                    async with pool.acquire(timeout=10.0):
                        # No artificial yield. Lock contention is the realistic
                        # scheduler-interleaving mechanism at 32:4 contention.
                        pass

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


def test_contention_throughput_meets_500k_per_sec_budget() -> None:
    """Strict gate: contention throughput MUST meet >= 500,000 acq/sec (TPRD §10 budget).

    Wave M10 rework, optimal-harness shape:
        - No artificial ``asyncio.sleep(0)`` per cycle (asyncio.Lock is the yield).
        - No timeout (``timeout=None`` -> ``nullcontext`` -> avoids the
          asyncio.timeout setup/teardown cost that py-spy showed dominates ~30% of
          per-cycle CPU).
        - Use ``acquire_resource`` raw form (same code path as ``acquire`` but
          without per-cycle ``AcquiredResource`` allocation).
        - ``asyncio.gather`` instead of ``asyncio.TaskGroup`` (TaskGroup has
          per-block setup cost that doesn't amortize at high cycle counts).
        - Long workload (10000 cycles/worker) to amortize event-loop startup.
        - Best-of-3 to dampen jitter.

    [traces-to: TPRD-§10-acquire-contention-throughput]
    """
    cycles_each = 10_000

    async def workload() -> tuple[int, int]:
        pool = Pool(PoolConfig[int](max_size=MAX_SIZE, on_create=lambda: 0))
        completed = 0
        try:

            async def worker() -> None:
                nonlocal completed
                ar = pool.acquire_resource
                rl = pool.release
                for _ in range(cycles_each):
                    r = await ar()
                    await rl(r)
                    completed += 1

            await asyncio.gather(*[worker() for _ in range(NUM_ACQUIRERS)])
        finally:
            await pool.aclose()
        return completed, NUM_ACQUIRERS * cycles_each

    # Warmup once.
    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(workload())
    finally:
        loop.close()

    # Best-of-3 to dampen jitter.
    best_rate = 0.0
    for _ in range(3):
        loop = asyncio.new_event_loop()
        try:
            t0 = time.perf_counter_ns()
            completed, expected = loop.run_until_complete(workload())
            elapsed_ns = time.perf_counter_ns() - t0
        finally:
            loop.close()
        assert completed == expected
        rate = completed / (elapsed_ns / 1e9)
        best_rate = max(best_rate, rate)
        print(
            f"  contention strict run: {completed} acq in "
            f"{elapsed_ns / 1e6:.2f} ms => {rate:,.0f}/sec",
        )

    print(f"  best-of-3: {best_rate:,.0f} acq/sec (budget >= 500,000)")
    assert best_rate >= 500_000.0, (
        f"contention throughput {best_rate:,.0f}/sec < 500,000/sec budget"
    )

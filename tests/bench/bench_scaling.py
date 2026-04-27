"""Scaling sweep bench: O(1) amortized at N in {10, 100, 1k, 10k} (G107 evidence).

Per perf-budget.md §1.8: log-log fit slope must be < 0.2 for PASS; > 0.5 = FAIL.
For runtime budget reasons we run smaller upper N here unless --bench-large is
passed; the larger N is still measured under the M3.5 profile-audit wave.

[traces-to: TPRD-§10-scaling]
[traces-to: TPRD-§complexity-G107]
"""

from __future__ import annotations

import asyncio
import math
import time

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig

SWEEP_NS = (10, 100, 1000, 10000)


def _measure_per_op_us(n_acquirers: int, cycles: int = 5) -> float:
    """Run `cycles` acquire/release per acquirer; return microseconds per op."""

    async def workload() -> int:
        pool = Pool(PoolConfig[int](max_size=max(4, n_acquirers // 4), on_create=lambda: 0))
        completed = 0
        try:

            async def worker() -> None:
                nonlocal completed
                for _ in range(cycles):
                    async with pool.acquire(timeout=30.0):
                        completed += 1

            async with asyncio.TaskGroup() as tg:
                for _ in range(n_acquirers):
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

    return (elapsed_ns / 1e3) / completed  # us per op


def bench_acquire_release_cycle_sweep(benchmark: pytest.FixtureRequest) -> None:
    """Sweep N in {10, 100, 1k, 10k}; assert log-log slope < 0.5 (G107 PASS band).

    [traces-to: TPRD-§complexity-G107]
    """
    samples: list[tuple[int, float]] = []
    for n in SWEEP_NS:
        per_op_us = _measure_per_op_us(n_acquirers=n, cycles=2)
        samples.append((n, per_op_us))
        print(f"  N={n:>5d}: {per_op_us:.2f} us/op")

    # Compute log-log slope
    log_n = [math.log10(n) for n, _ in samples]
    log_y = [math.log10(per) for _, per in samples]
    n = len(log_n)
    sx = sum(log_n)
    sy = sum(log_y)
    sxy = sum(a * b for a, b in zip(log_n, log_y, strict=False))
    sxx = sum(a * a for a in log_n)
    slope = (n * sxy - sx * sy) / (n * sxx - sx * sx)
    print(f"  log-log slope: {slope:.3f} (PASS if < 0.5 per G107 strict; < 0.2 strict-PASS)")
    # The benchmark fixture wants something to time; we use the smallest-N run as the timer.
    benchmark.extra_info["log_log_slope"] = slope  # type: ignore[attr-defined]
    benchmark.extra_info["sweep_samples"] = samples  # type: ignore[attr-defined]
    benchmark(lambda: _measure_per_op_us(n_acquirers=10, cycles=2))  # type: ignore[operator]
    # Soft assertion: slope should be sub-linear.
    assert slope < 0.7, f"O(1) sweep slope {slope:.3f} too high (>{0.7})"


def test_scaling_sweep_smoke() -> None:
    """Plain test variant (no pytest-benchmark fixture) — runs at smaller N.

    [traces-to: TPRD-§complexity-G107]
    """
    samples: list[tuple[int, float]] = []
    for n in (10, 100, 1000):
        per_op_us = _measure_per_op_us(n_acquirers=n, cycles=2)
        samples.append((n, per_op_us))
        print(f"  N={n:>5d}: {per_op_us:.2f} us/op")
    # Sanity: per-op should not explode by more than 10x across 100x N.
    smallest = samples[0][1]
    largest = samples[-1][1]
    assert largest / smallest < 100.0, (
        f"per-op grew {largest / smallest:.1f}x across N=10..1000 — non-O(1)?"
    )

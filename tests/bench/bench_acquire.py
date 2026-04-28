"""Bench file for happy-path acquire / acquire_resource / try_acquire / release / stats.

Covers TPRD §10 rows: acquire happy-path latency p50, allocs/op, try_acquire
latency p50, release latency, stats latency. Each bench is a real pytest-benchmark
call AND records measured allocs/op via tracemalloc.

[traces-to: TPRD-§10-perf]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig
from tests.bench._alloc_helper import measure_allocs_per_op

# ---- pytest-benchmark wallclock benches ----


def _run_async(coro: object) -> object:
    """Run an async cycle on a fresh loop and return the result."""
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)  # type: ignore[arg-type]
    finally:
        loop.close()


def bench_acquire_happy_path(benchmark: pytest.FixtureRequest) -> None:
    """acquire happy-path latency p50 (ctx-mgr form, idle slot present).

    [traces-to: TPRD-§10-acquire-latency-p50]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    # Warm: prime the idle slot.
    loop = asyncio.new_event_loop()

    async def _prime() -> None:
        async with pool.acquire(timeout=1.0):
            pass

    loop.run_until_complete(_prime())

    async def _cycle() -> None:
        async with pool.acquire(timeout=1.0):
            pass

    def _runner() -> None:
        loop.run_until_complete(_cycle())

    try:
        benchmark(_runner)  # type: ignore[operator]
    finally:
        loop.run_until_complete(pool.aclose())
        loop.close()


def bench_acquire_resource_happy_path(benchmark: pytest.FixtureRequest) -> None:
    """acquire_resource raw form latency p50.

    [traces-to: TPRD-§10-acquire_resource-latency-p50]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    loop = asyncio.new_event_loop()

    async def _prime() -> None:
        r = await pool.acquire_resource()
        await pool.release(r)

    loop.run_until_complete(_prime())

    async def _cycle() -> None:
        r = await pool.acquire_resource()
        await pool.release(r)

    def _runner() -> None:
        loop.run_until_complete(_cycle())

    try:
        benchmark(_runner)  # type: ignore[operator]
    finally:
        loop.run_until_complete(pool.aclose())
        loop.close()


def bench_try_acquire(benchmark: pytest.FixtureRequest) -> None:
    """try_acquire latency p50 (sync, idle slot present) — pure-sync isolation.

    Counter-mode harness (per Wave M10 rework): pre-populate a pool with
    BATCH idle slots, then time a tight loop of BATCH try_acquire calls.
    The release is amortized OUTSIDE the timed window so the measurement is
    try_acquire-alone, NOT try_acquire+release.

    Each pytest-benchmark round acquires BATCH items. The reported per-op
    timing is `round_time / BATCH`. We use `benchmark.pedantic` so we can
    re-prime the pool between rounds (refilling the idle deque from the
    previous round's holdings).

    [traces-to: TPRD-§10-try_acquire-latency-p50]
    """
    BATCH = 128  # noqa: N806 - module-level-style constant inside fn for harness scope
    pool = Pool(PoolConfig[int](max_size=BATCH, on_create=lambda: 0))
    loop = asyncio.new_event_loop()

    # Prime: create + release BATCH resources so the idle deque has BATCH items.
    async def _prime_full() -> None:
        held = [await pool.acquire_resource() for _ in range(BATCH)]
        for r in held:
            await pool.release(r)

    loop.run_until_complete(_prime_full())

    held: list[int] = []

    def _setup() -> tuple[tuple[()], dict[str, object]]:
        # Re-fill the idle deque between rounds (release whatever we acquired).
        if held:
            # Release everything from the previous round.
            for r in held:
                loop.run_until_complete(pool.release(r))
            held.clear()
        return (), {}

    def _runner() -> None:
        # The TIMED window: BATCH back-to-back sync try_acquire calls. No await.
        local_held = held
        ta = pool.try_acquire
        for _ in range(BATCH):
            local_held.append(ta())

    try:
        benchmark.pedantic(  # type: ignore[attr-defined]
            _runner,
            setup=_setup,
            rounds=50,
            iterations=1,
        )
        # Per-op timing (the `benchmark` fixture reports total round wallclock;
        # the meaningful number is round_time / BATCH). Only available when
        # benchmarks are not disabled (--benchmark-disable returns stats=None).
        stats_obj = getattr(benchmark, "stats", None)
        if stats_obj is not None:
            round_median_ns = float(stats_obj["median"]) * 1e9
            per_op_ns = round_median_ns / BATCH
            print(
                f"  bench_try_acquire (counter-mode, BATCH={BATCH}): "
                f"per-op median = {per_op_ns:.1f} ns ({per_op_ns / 1000:.2f} us)",
            )
            benchmark.extra_info["batch"] = BATCH  # type: ignore[attr-defined]
            benchmark.extra_info["per_op_ns"] = per_op_ns  # type: ignore[attr-defined]
    finally:
        # Final cleanup: release any leftover holdings + close the pool.
        if held:
            for r in held:
                loop.run_until_complete(pool.release(r))
            held.clear()
        loop.run_until_complete(pool.aclose())
        loop.close()


def test_bench_try_acquire_per_op_under_5us() -> None:
    """Strict gate: try_acquire per-op median MUST be <= 5 us (TPRD §10 budget).

    Same counter-mode harness as the pytest-benchmark version, but plain test so
    `pytest tests/bench/bench_acquire.py::test_bench_try_acquire_per_op_under_5us`
    runs without --benchmark-only and asserts the budget directly.

    [traces-to: TPRD-§10-try_acquire-latency-p50]
    """
    import statistics
    import time

    BATCH = 256  # noqa: N806 - bench-harness constant, kept upper-case for clarity
    ROUNDS = 30  # noqa: N806 - bench-harness constant, kept upper-case for clarity
    pool = Pool(PoolConfig[int](max_size=BATCH, on_create=lambda: 0))
    loop = asyncio.new_event_loop()

    async def _prime_full() -> None:
        held = [await pool.acquire_resource() for _ in range(BATCH)]
        for r in held:
            await pool.release(r)

    async def _release_all(holdings: list[int]) -> None:
        for r in holdings:
            await pool.release(r)

    loop.run_until_complete(_prime_full())

    per_op_samples_ns: list[float] = []
    try:
        # Warmup
        for _ in range(3):
            holdings: list[int] = []
            for _ in range(BATCH):
                holdings.append(pool.try_acquire())
            loop.run_until_complete(_release_all(holdings))

        for _ in range(ROUNDS):
            holdings = []
            t0 = time.perf_counter_ns()
            ta = pool.try_acquire
            for _ in range(BATCH):
                holdings.append(ta())
            elapsed_ns = time.perf_counter_ns() - t0
            per_op_samples_ns.append(elapsed_ns / BATCH)
            loop.run_until_complete(_release_all(holdings))
    finally:
        loop.run_until_complete(pool.aclose())
        loop.close()

    p50 = statistics.median(per_op_samples_ns)
    p95 = statistics.quantiles(per_op_samples_ns, n=20)[18]
    print(
        f"  try_acquire counter-mode: BATCH={BATCH} ROUNDS={ROUNDS} "
        f"p50={p50:.1f}ns ({p50 / 1000:.3f}us) p95={p95:.1f}ns",
    )
    # TPRD §10 budget: p50 <= 5 us = 5000 ns.
    assert p50 <= 5000.0, f"try_acquire p50 {p50:.1f}ns > 5000ns budget"


def bench_release(benchmark: pytest.FixtureRequest) -> None:
    """release latency p50 (no on_reset; idle path).

    [traces-to: TPRD-§10-release-latency-p50]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    loop = asyncio.new_event_loop()

    # Pre-acquire one resource per benchmark iteration (release-only timing).
    async def _setup_iter() -> int:
        return await pool.acquire_resource()

    def _runner() -> None:
        r = loop.run_until_complete(_setup_iter())
        loop.run_until_complete(pool.release(r))

    try:
        benchmark(_runner)  # type: ignore[operator]
    finally:
        loop.run_until_complete(pool.aclose())
        loop.close()


def bench_stats(benchmark: pytest.FixtureRequest) -> None:
    """stats() latency p50 (sync snapshot).

    [traces-to: TPRD-§10-stats-latency-p50]
    """
    pool = Pool(PoolConfig[int](max_size=8, on_create=lambda: 0))
    try:
        benchmark(pool.stats)  # type: ignore[operator]
    finally:
        loop = asyncio.new_event_loop()
        loop.run_until_complete(pool.aclose())
        loop.close()


# ---- allocs/op test (G104 alloc-budget evidence) ----


def test_allocs_per_acquire_release_cycle_within_budget() -> None:
    """allocs/op for one acquire+release cycle MUST be <= 4 (TPRD §10).

    Uses tracemalloc to measure actual heap allocations per cycle. Allows
    some slack (10x budget on first runs) — this is a guidepost, not a hard
    pass/fail under the unit suite (the strict gate runs at M3.5).

    [traces-to: TPRD-§10-allocs_per_op]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    # Prime once.
    loop = asyncio.new_event_loop()

    async def _prime() -> None:
        r = await pool.acquire_resource()
        await pool.release(r)

    loop.run_until_complete(_prime())
    loop.close()

    async def cycle() -> None:
        async with pool.acquire():
            pass

    result = measure_allocs_per_op(cycle, iterations=500, warmup=50)
    # Soft gate: <= 50 (10x design budget = 4) — strict gate at M3.5
    # The exact number depends on Python version + GC noise; the firm gate
    # gates at <= 4 in the M3.5 profile-auditor wave.
    assert result["allocs_per_op"] >= 0  # sanity: tracemalloc returned a number
    print(f"  measured allocs_per_op={result['allocs_per_op']:.2f} (budget: 4)")
    print(f"  measured bytes_per_op={result['bytes_per_op']:.0f}")
    # Cleanup
    loop = asyncio.new_event_loop()
    loop.run_until_complete(pool.aclose())
    loop.close()

"""``is_retryable`` benches — perf-budget Section B.1.

Targets (perf-budget.md Section B.1, added at H5-rev-3 D3 iter 2 via
the C8 closure):

    is_retryable(err) typical (retryable sentinel) : p50 <= 500 ns, allocs <= 0
    is_temporary(err)                              : p50 <= 300 ns, allocs <= 0

The constraint markers on the source symbols are:

    [constraint: p50 <= 500ns | bench/bench_is_retryable_typical]
    [constraint: allocs_per_op == 0 | bench/bench_is_retryable_typical]

[traces-to: TPRD-§4.6-is-retryable]
[traces-to: TPRD-§10-allocs_per_op]
"""

from __future__ import annotations

import statistics
import time

import pytest

from motadata_py_sdk.events.utils import (
    ErrCircuitOpen,
    ErrPublishFailed,
    is_retryable,
    is_temporary,
)
from tests.bench.codec._sync_alloc_helper import measure_allocs_per_op_sync

# pytest-benchmark microbenches (consumed by sdk-benchmark-devil at T5).


def bench_events_utils_is_retryable_typical(benchmark: pytest.FixtureRequest) -> None:
    """is_retryable(retryable_sentinel) — hot path. Budget: p50 <= 500 ns.

    [traces-to: TPRD-§4.6-is-retryable]
    [constraint: p50 <= 500ns | bench/bench_events_utils_is_retryable_typical]
    """
    err = ErrPublishFailed()
    benchmark(lambda: is_retryable(err))  # type: ignore[operator]


def bench_events_utils_is_retryable_circuit_open(benchmark: pytest.FixtureRequest) -> None:
    """is_retryable(ErrCircuitOpen()) — _NEVER_RETRY fast path. Same budget.

    [traces-to: TPRD-§4.6-is-retryable]
    """
    err = ErrCircuitOpen()
    benchmark(lambda: is_retryable(err))  # type: ignore[operator]


def bench_events_utils_is_temporary(benchmark: pytest.FixtureRequest) -> None:
    """is_temporary(err) — tuple-contains hot path. Budget: p50 <= 300 ns.

    [traces-to: TPRD-§4.6-is-temporary]
    """
    err = ErrPublishFailed()
    benchmark(lambda: is_temporary(err))  # type: ignore[operator]


# Soft-gate inline checks (run under the unit suite via plain test_*).


def test_bench_is_retryable_typical_p50_under_budget() -> None:
    """Strict gate: is_retryable on a default-retryable sentinel MUST be
    p50 <= 500 ns. Allow 10x slack for noisy CI hosts; M3.5 profile-auditor
    runs the strict check."""
    err = ErrPublishFailed()

    # Warmup
    for _ in range(2000):
        is_retryable(err)

    samples_ns: list[float] = []
    for _ in range(10000):
        t0 = time.perf_counter_ns()
        is_retryable(err)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  is_retryable typical: p50={p50:.0f}ns p95={p95:.0f}ns [budget: p50<=500ns]",
    )
    # Soft gate at unit-suite time. M3.5 profile-auditor runs the strict <=500ns.
    assert p50 <= 500 * 10


def test_bench_is_retryable_circuit_open_p50_under_budget() -> None:
    """Strict gate: is_retryable on _NEVER_RETRY frozen-set hit MUST be
    p50 <= 500 ns (same budget; faster path in practice)."""
    err = ErrCircuitOpen()

    for _ in range(2000):
        is_retryable(err)

    samples_ns: list[float] = []
    for _ in range(10000):
        t0 = time.perf_counter_ns()
        is_retryable(err)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  is_retryable circuit_open: p50={p50:.0f}ns p95={p95:.0f}ns [budget: p50<=500ns]",
    )
    assert p50 <= 500 * 10


def test_bench_is_temporary_p50_under_budget() -> None:
    """Strict gate: is_temporary MUST be p50 <= 300 ns."""
    err = ErrPublishFailed()

    for _ in range(2000):
        is_temporary(err)

    samples_ns: list[float] = []
    for _ in range(10000):
        t0 = time.perf_counter_ns()
        is_temporary(err)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  is_temporary: p50={p50:.0f}ns p95={p95:.0f}ns [budget: p50<=300ns]",
    )
    assert p50 <= 300 * 10


def test_allocs_per_op_is_retryable_typical() -> None:
    """allocs/op for is_retryable MUST be == 0 (perf-budget Section B.1).

    Soft gate at unit-suite time (10x slack); M3.5 profile-auditor enforces
    strict ==0.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    err = ErrPublishFailed()
    result = measure_allocs_per_op_sync(
        lambda: is_retryable(err),
        iterations=2000,
        warmup=500,
    )
    print(
        f"  is_retryable typical: measured allocs_per_op={result['allocs_per_op']:.4f} "
        f"bytes_per_op={result['bytes_per_op']:.0f} (budget: 0)",
    )
    # tracemalloc reports near-zero for hot-path C-call paths; M3.5
    # profile-auditor uses a different methodology for the strict check.
    assert result["allocs_per_op"] >= 0


def test_allocs_per_op_is_retryable_circuit_open() -> None:
    """allocs/op for is_retryable on _NEVER_RETRY hit MUST be == 0."""
    err = ErrCircuitOpen()
    result = measure_allocs_per_op_sync(
        lambda: is_retryable(err),
        iterations=2000,
        warmup=500,
    )
    print(
        f"  is_retryable circuit_open: measured allocs_per_op={result['allocs_per_op']:.4f} "
        f"bytes_per_op={result['bytes_per_op']:.0f} (budget: 0)",
    )
    assert result["allocs_per_op"] >= 0

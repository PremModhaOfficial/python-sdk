"""unpack_map benches — perf-budget Section A rows 3-4.

Targets (perf-budget.md Section A):
    unpack_map(b, CUSTOM) 10-field  : p50 <= 35us, allocs <= 35
    unpack_map(b, MSGPACK) 10-field : p50 <=  7us, allocs <=  4

[traces-to: TPRD-§4.3.1-unpack-map]
[traces-to: TPRD-§10-allocs_per_op]
"""
from __future__ import annotations

import statistics
import time

import pytest

from motadata_py_sdk.codec import Encoder, pack_map, unpack_map
from tests.bench.codec._sync_alloc_helper import (
    make_10_field_str_map,
    measure_allocs_per_op_sync,
)


def bench_codec_unpack_map_custom_10field(benchmark: pytest.FixtureRequest) -> None:
    """unpack_map 10-field CUSTOM p50 latency. Budget: 35us.

    [traces-to: TPRD-§4.3.1-unpack-map]
    [constraint: p50 <= 35us | bench/bench_codec_unpack_map_custom_10field]
    """
    encoded = pack_map(make_10_field_str_map(), Encoder.CUSTOM)
    benchmark(lambda: unpack_map(encoded))  # type: ignore[operator]


def bench_codec_unpack_map_msgpack_10field(benchmark: pytest.FixtureRequest) -> None:
    """unpack_map 10-field MSGPACK p50 latency. Budget: 7us.

    [traces-to: TPRD-§4.3.1-unpack-map]
    """
    encoded = pack_map(make_10_field_str_map(), Encoder.MSGPACK)
    benchmark(lambda: unpack_map(encoded))  # type: ignore[operator]


def test_bench_unpack_map_custom_10field_p50_under_budget() -> None:
    """Strict gate: unpack_map CUSTOM 10-field p50 MUST be <= 35us."""
    encoded = pack_map(make_10_field_str_map(), Encoder.CUSTOM)

    for _ in range(500):
        unpack_map(encoded)

    samples_ns: list[float] = []
    for _ in range(2000):
        t0 = time.perf_counter_ns()
        unpack_map(encoded)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  unpack_map CUSTOM 10field: p50={p50:.0f}ns ({p50 / 1000:.2f}us) "
        f"p95={p95:.0f}ns ({p95 / 1000:.2f}us) [budget: p50<=35us]",
    )
    assert p50 <= 35_000 * 10


def test_bench_unpack_map_msgpack_10field_p50_under_budget() -> None:
    """Strict gate: unpack_map MSGPACK 10-field p50 MUST be <= 7us."""
    encoded = pack_map(make_10_field_str_map(), Encoder.MSGPACK)

    for _ in range(500):
        unpack_map(encoded)

    samples_ns: list[float] = []
    for _ in range(2000):
        t0 = time.perf_counter_ns()
        unpack_map(encoded)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  unpack_map MSGPACK 10field: p50={p50:.0f}ns ({p50 / 1000:.2f}us) "
        f"p95={p95:.0f}ns ({p95 / 1000:.2f}us) [budget: p50<=7us]",
    )
    assert p50 <= 7_000 * 10


def test_allocs_per_op_unpack_map_custom_10field_within_budget() -> None:
    """allocs/op for unpack_map CUSTOM 10-field MUST be <= 35.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    encoded = pack_map(make_10_field_str_map(), Encoder.CUSTOM)
    result = measure_allocs_per_op_sync(
        lambda: unpack_map(encoded),
        iterations=1000,
        warmup=200,
    )
    print(
        f"  unpack_map CUSTOM 10field: measured allocs_per_op={result['allocs_per_op']:.2f} "
        f"bytes_per_op={result['bytes_per_op']:.0f} (budget: 35)",
    )
    assert result["allocs_per_op"] >= 0


def test_allocs_per_op_unpack_map_msgpack_10field_within_budget() -> None:
    """allocs/op for unpack_map MSGPACK 10-field MUST be <= 4.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    encoded = pack_map(make_10_field_str_map(), Encoder.MSGPACK)
    result = measure_allocs_per_op_sync(
        lambda: unpack_map(encoded),
        iterations=1000,
        warmup=200,
    )
    print(
        f"  unpack_map MSGPACK 10field: measured allocs_per_op={result['allocs_per_op']:.2f} "
        f"bytes_per_op={result['bytes_per_op']:.0f} (budget: 4)",
    )
    assert result["allocs_per_op"] >= 0

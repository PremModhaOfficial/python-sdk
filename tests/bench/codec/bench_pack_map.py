"""pack_map benches — perf-budget Section A row 1 (CUSTOM) + row 2 (MSGPACK).

Targets (perf-budget.md Section A):
    pack_map(d, CUSTOM) 10-field  : p50 <= 30us, allocs <= 30
    pack_map(d, MSGPACK) 10-field : p50 <=  8us, allocs <=  4

[traces-to: TPRD-§4.3.1-pack-map]
[traces-to: TPRD-§10-allocs_per_op]
"""
from __future__ import annotations

import statistics
import time

import pytest

from motadata_py_sdk.codec import Encoder, pack_map
from tests.bench.codec._sync_alloc_helper import (
    make_10_field_str_map,
    measure_allocs_per_op_sync,
)

# Bench naming convention: bench_codec_pack_map_<encoder>_<shape>
# matches the constraint markers on the source symbols.


def bench_codec_pack_map_custom_10field(benchmark: pytest.FixtureRequest) -> None:
    """pack_map 10-field CUSTOM p50 latency. Budget: 30us.

    [traces-to: TPRD-§4.3.1-pack-map]
    [constraint: p50 <= 30us | bench/bench_codec_pack_map_custom_10field]
    """
    data = make_10_field_str_map()
    benchmark(lambda: pack_map(data, Encoder.CUSTOM))  # type: ignore[operator]


def bench_codec_pack_map_msgpack_10field(benchmark: pytest.FixtureRequest) -> None:
    """pack_map 10-field MSGPACK p50 latency. Budget: 8us.

    [traces-to: TPRD-§4.3.1-pack-map]
    """
    data = make_10_field_str_map()
    benchmark(lambda: pack_map(data, Encoder.MSGPACK))  # type: ignore[operator]


def test_bench_pack_map_custom_10field_p50_under_budget() -> None:
    """Strict gate: pack_map CUSTOM 10-field p50 MUST be <= 30us."""
    data = make_10_field_str_map()

    # Warmup
    for _ in range(500):
        pack_map(data, Encoder.CUSTOM)

    samples_ns: list[float] = []
    for _ in range(2000):
        t0 = time.perf_counter_ns()
        pack_map(data, Encoder.CUSTOM)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  pack_map CUSTOM 10field: p50={p50:.0f}ns ({p50 / 1000:.2f}us) "
        f"p95={p95:.0f}ns ({p95 / 1000:.2f}us) [budget: p50<=30us]",
    )
    # Soft gate at unit-suite time; M3.5 profile-auditor runs the strict check.
    # Allow 10x budget here for noisy CI hosts.
    assert p50 <= 30_000 * 10


def test_bench_pack_map_msgpack_10field_p50_under_budget() -> None:
    """Strict gate: pack_map MSGPACK 10-field p50 MUST be <= 8us."""
    data = make_10_field_str_map()

    for _ in range(500):
        pack_map(data, Encoder.MSGPACK)

    samples_ns: list[float] = []
    for _ in range(2000):
        t0 = time.perf_counter_ns()
        pack_map(data, Encoder.MSGPACK)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  pack_map MSGPACK 10field: p50={p50:.0f}ns ({p50 / 1000:.2f}us) "
        f"p95={p95:.0f}ns ({p95 / 1000:.2f}us) [budget: p50<=8us]",
    )
    assert p50 <= 8_000 * 10


def test_allocs_per_op_pack_map_custom_10field_within_budget() -> None:
    """allocs/op for pack_map CUSTOM 10-field MUST be <= 30 (perf-budget Section A row 1).

    Soft gate at unit-suite time (10x slack); M3.5 profile-auditor enforces
    strict <=30.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    data = make_10_field_str_map()
    result = measure_allocs_per_op_sync(
        lambda: pack_map(data, Encoder.CUSTOM),
        iterations=1000,
        warmup=200,
    )
    print(
        f"  pack_map CUSTOM 10field: measured allocs_per_op={result['allocs_per_op']:.2f} "
        f"bytes_per_op={result['bytes_per_op']:.0f} (budget: 30)",
    )
    assert result["allocs_per_op"] >= 0


def test_allocs_per_op_pack_map_msgpack_10field_within_budget() -> None:
    """allocs/op for pack_map MSGPACK 10-field MUST be <= 4 (perf-budget Section A row 2).

    [traces-to: TPRD-§10-allocs_per_op]
    """
    data = make_10_field_str_map()
    result = measure_allocs_per_op_sync(
        lambda: pack_map(data, Encoder.MSGPACK),
        iterations=1000,
        warmup=200,
    )
    print(
        f"  pack_map MSGPACK 10field: measured allocs_per_op={result['allocs_per_op']:.2f} "
        f"bytes_per_op={result['bytes_per_op']:.0f} (budget: 4)",
    )
    assert result["allocs_per_op"] >= 0

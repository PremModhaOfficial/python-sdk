"""msgpack_unpack_safe bench — measures the DoS-safe wrapper overhead.

Compared against `bench_msgpack_pack.py` informational numbers to isolate
the cost of the per-container caps.

[traces-to: TPRD-§4.3.2-msgpack-DoS-safety]
"""
from __future__ import annotations

import statistics
import time

import pytest

from motadata_py_sdk.codec import msgpack_unpack_safe
from motadata_py_sdk.codec._msgpack import msgpack_pack
from tests.bench.codec._sync_alloc_helper import (
    make_10_field_str_map,
    measure_allocs_per_op_sync,
)


def bench_msgpack_unpack_safe_10field(benchmark: pytest.FixtureRequest) -> None:
    """msgpack_unpack_safe 10-field p50 latency (DoS caps applied).

    [traces-to: TPRD-§4.3.2-msgpack-DoS-safety]
    """
    encoded = msgpack_pack(make_10_field_str_map())
    benchmark(lambda: msgpack_unpack_safe(encoded))  # type: ignore[operator]


def test_bench_msgpack_unpack_safe_10field_baseline() -> None:
    """Baseline measurement: msgpack_unpack_safe 10-field — informational."""
    encoded = msgpack_pack(make_10_field_str_map())

    for _ in range(500):
        msgpack_unpack_safe(encoded)

    samples_ns: list[float] = []
    for _ in range(2000):
        t0 = time.perf_counter_ns()
        msgpack_unpack_safe(encoded)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  msgpack_unpack_safe 10field: p50={p50:.0f}ns ({p50 / 1000:.2f}us) "
        f"p95={p95:.0f}ns ({p95 / 1000:.2f}us) [oracle ref: ~5us]",
    )


def test_allocs_per_op_msgpack_unpack_safe_10field() -> None:
    """allocs/op for msgpack_unpack_safe 10-field — informational baseline.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    encoded = msgpack_pack(make_10_field_str_map())
    result = measure_allocs_per_op_sync(
        lambda: msgpack_unpack_safe(encoded),
        iterations=1000,
        warmup=200,
    )
    print(
        f"  msgpack_unpack_safe 10field: measured allocs_per_op={result['allocs_per_op']:.2f} "
        f"bytes_per_op={result['bytes_per_op']:.0f}",
    )
    assert result["allocs_per_op"] >= 0

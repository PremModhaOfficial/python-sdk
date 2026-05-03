"""msgpack_pack bench — measures the C-extension-only path (no facade overhead).

Provides a comparison number against the facade pack_map(MSGPACK) bench in
bench_pack_map.py to isolate facade overhead from msgpack-library cost.

[traces-to: TPRD-§4.3.2-MsgPack]
"""
from __future__ import annotations

import statistics
import time

import pytest

from motadata_py_sdk.codec._msgpack import msgpack_pack
from tests.bench.codec._sync_alloc_helper import (
    make_10_field_str_map,
    measure_allocs_per_op_sync,
)


def bench_msgpack_pack_10field(benchmark: pytest.FixtureRequest) -> None:
    """msgpack_pack 10-field p50 latency (no codec header byte; raw msgpack).

    [traces-to: TPRD-§4.3.2-MsgPack]
    """
    data = make_10_field_str_map()
    benchmark(lambda: msgpack_pack(data))  # type: ignore[operator]


def test_bench_msgpack_pack_10field_baseline() -> None:
    """Baseline measurement: msgpack_pack 10-field — informational, no gate.

    Reference oracle in perf-budget.md Section A row 2 is ~6us p50 for
    msgpack.packb on a 10-field dict.
    """
    data = make_10_field_str_map()

    for _ in range(500):
        msgpack_pack(data)

    samples_ns: list[float] = []
    for _ in range(2000):
        t0 = time.perf_counter_ns()
        msgpack_pack(data)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  msgpack_pack 10field (raw): p50={p50:.0f}ns ({p50 / 1000:.2f}us) "
        f"p95={p95:.0f}ns ({p95 / 1000:.2f}us) [oracle ref: ~6us]",
    )


def test_allocs_per_op_msgpack_pack_10field() -> None:
    """allocs/op for raw msgpack_pack 10-field — informational baseline.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    data = make_10_field_str_map()
    result = measure_allocs_per_op_sync(
        lambda: msgpack_pack(data),
        iterations=1000,
        warmup=200,
    )
    print(
        f"  msgpack_pack 10field (raw): measured allocs_per_op={result['allocs_per_op']:.2f} "
        f"bytes_per_op={result['bytes_per_op']:.0f}",
    )
    assert result["allocs_per_op"] >= 0

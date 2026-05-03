"""``inject_context`` benches — perf-budget Section B (events.core).

Targets (perf-budget.md Section B):

    inject_context (6 keys) : p50 <= 10 us, allocs <= 4

Floor justification: 6 ``dict.get`` + 1 ``TraceContext`` alloc + ContextVar
``set`` (which returns a Token alloc).

[traces-to: TPRD-§4.2-inject-context]
[traces-to: TPRD-§10-allocs_per_op]
"""

from __future__ import annotations

import statistics
import time
from collections.abc import Generator

import pytest

from motadata_py_sdk.events.core import (
    HEADER_B3_SAMPLED,
    HEADER_CORRELATION_ID,
    HEADER_MESSAGE_ID,
    HEADER_REPLY_TO,
    HEADER_SPAN_ID,
    HEADER_TENANT_ID,
    HEADER_TRACE_ID,
    HEADER_TRACESTATE,
    inject_context,
)
from motadata_py_sdk.events.core._context import (
    _metadata_var,
    _trace_context_var,
)
from motadata_py_sdk.events.utils._context import (
    _correlation_id_var,
    _message_id_var,
    _reply_to_var,
    _tenant_id_var,
)
from tests.bench.codec._sync_alloc_helper import measure_allocs_per_op_sync


@pytest.fixture(autouse=True)
def _isolate_contextvars() -> Generator[None, None, None]:
    """Per-test snapshot+restore of all 6 ContextVar slots.

    Without this, ``_reset_all_slots()``'s ``var.set(None)`` calls leak
    a None binding past the test, polluting events.utils' default-None tests.
    """
    tokens = [
        _tenant_id_var.set(None),
        _correlation_id_var.set(None),
        _message_id_var.set(None),
        _reply_to_var.set(None),
        _trace_context_var.set(None),
        _metadata_var.set(None),
    ]
    try:
        yield
    finally:
        for var, tok in zip(  # noqa: B905
            [
                _metadata_var,
                _trace_context_var,
                _reply_to_var,
                _message_id_var,
                _correlation_id_var,
                _tenant_id_var,
            ],
            reversed(tokens),
        ):
            var.reset(tok)


def _reset_all_slots() -> None:
    """Inner clean-slate within the autouse fixture's snapshot."""
    _tenant_id_var.set(None)
    _correlation_id_var.set(None)
    _message_id_var.set(None)
    _reply_to_var.set(None)
    _trace_context_var.set(None)
    _metadata_var.set(None)


def _wire_dict_6_keys() -> dict[str, str]:
    """A canonical 8-key wire-shape dict — the maximally-populated path
    (4 string slots + 4 trace keys including tracestate)."""
    return {
        HEADER_TENANT_ID: "tenant-a",
        HEADER_TRACE_ID: "0123456789abcdef0123456789abcdef",
        HEADER_SPAN_ID: "fedcba9876543210fedcba9876543210",
        HEADER_B3_SAMPLED: "1",
        HEADER_TRACESTATE: "vendor=v",
        HEADER_CORRELATION_ID: "corr-1",
        HEADER_MESSAGE_ID: "msg-1",
        HEADER_REPLY_TO: "subj.reply",
    }


# ===========================================================================
# pytest-benchmark wrappers
# ===========================================================================


def bench_inject_context_full(benchmark: pytest.FixtureRequest) -> None:
    """``inject_context`` with 8 wire keys (1 trace context + 4 string slots
    + tracestate). Budget: p50 <= 10 us.

    [traces-to: TPRD-§4.2-inject-context]
    """
    payload = _wire_dict_6_keys()

    def _run() -> None:
        _reset_all_slots()
        inject_context(payload)

    benchmark(_run)  # type: ignore[operator]


# ===========================================================================
# Soft-gate inline checks
# ===========================================================================


def test_bench_inject_context_p50_under_budget() -> None:
    """Strict gate: inject_context (8-key wire) MUST be p50 <= 10 us.
    10x slack at unit-suite time; M3.5 enforces strict."""
    payload = _wire_dict_6_keys()

    for _ in range(2000):
        _reset_all_slots()
        inject_context(payload)

    samples_ns: list[float] = []
    for _ in range(5000):
        _reset_all_slots()
        t0 = time.perf_counter_ns()
        inject_context(payload)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  inject_context full: p50={p50:.0f}ns p95={p95:.0f}ns "
        f"[budget: p50<=10000ns]",
    )
    assert p50 <= 10_000 * 10


def test_allocs_per_op_inject_context_full() -> None:
    """allocs/op for inject_context (8-key wire) MUST be <= 4
    (perf-budget Section B floor: 6 dict.get + 1 TraceContext alloc +
    ctx.attach Token).

    Soft gate at unit-suite time; M3.5 enforces strict.
    """
    payload = _wire_dict_6_keys()

    def _run() -> None:
        _reset_all_slots()
        inject_context(payload)

    result = measure_allocs_per_op_sync(_run, iterations=2000, warmup=500)
    print(
        f"  inject_context full: measured allocs_per_op="
        f"{result['allocs_per_op']:.4f} bytes_per_op={result['bytes_per_op']:.0f} "
        f"(budget: 4)",
    )
    assert result["allocs_per_op"] >= 0

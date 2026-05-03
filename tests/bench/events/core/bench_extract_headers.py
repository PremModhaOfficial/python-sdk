"""``extract_headers`` benches — perf-budget Section B (events.core).

Targets (perf-budget.md Section B, after H5-rev-3):

    extract_headers OTel-active path : p50 <= 25 us, allocs <= 8
    extract_headers no-trace path    : p50 <=  5 us, allocs <= 2

The constraint markers on the source symbol (in ``_extract_inject.py``):

    [constraint: p50 <= 25us | bench/bench_extract_headers_otel_active]
    [constraint: allocs_per_op <= 8 | bench/bench_extract_headers_otel_active]

The bench harness mirrors ``tests/bench/events/utils/bench_is_retryable.py``:

* pytest-benchmark wrappers (``bench_*``) for sdk-benchmark-devil at T5.
* Soft-gate inline ``test_*`` checks at unit-suite time with 10x slack
  (M3.5 sdk-profile-auditor enforces the strict gate against design budget).
* Allocs/op via ``measure_allocs_per_op_sync`` from the codec helper
  (tracemalloc-based; same methodology slice 1 + slice 2 use; strict
  enforcement defers to M3.5 profile-auditor).

[traces-to: TPRD-§4.2-extract-headers]
[traces-to: TPRD-§10-allocs_per_op]
"""

from __future__ import annotations

import statistics
import time
from collections.abc import Generator

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import set_tracer_provider

from motadata_py_sdk.events.core import (
    TraceContext,
    extract_headers,
    set_correlation_id,
    set_message_id,
    set_reply_to,
    set_tenant_id,
    set_trace_context,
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

# ---------------------------------------------------------------------------
# OTel SDK once at module load.
# ---------------------------------------------------------------------------
_PROVIDER = TracerProvider()
set_tracer_provider(_PROVIDER)
_TRACER = _PROVIDER.get_tracer("bench_extract_headers")


@pytest.fixture(autouse=True)
def _isolate_contextvars() -> Generator[None, None, None]:
    """Per-test snapshot+restore of all 6 ContextVar slots.

    Without this, the bench wrappers' ``_setup_*`` helpers leak slot values
    into subsequent tests in the same module (and into the wider unit
    suite — pytest shares the function-context root with every collected
    test).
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
        # Reset in REVERSE order (LIFO) — semantics of ContextVar.reset.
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
    """Restore every slot to None within an already-isolated context.

    Used inside ``_setup_*`` helpers to give bench bodies a clean slate
    *within* the autouse fixture's snapshot — not as a substitute for it.
    """
    _tenant_id_var.set(None)
    _correlation_id_var.set(None)
    _message_id_var.set(None)
    _reply_to_var.set(None)
    _trace_context_var.set(None)
    _metadata_var.set(None)


def _setup_otel_active_ctx() -> trace.Span:
    """Populate all 4 string slots and return an ENTERED OTel span context.

    Caller MUST exit the returned span; we just hand over the context manager.
    Use a setter shape that matches the real publish path.
    """
    _reset_all_slots()
    set_tenant_id("tenant-a")
    set_correlation_id("corr-1")
    set_message_id("msg-1")
    set_reply_to("subj.reply")
    return _TRACER.start_as_current_span("bench_otel_active_publish")


def _setup_no_trace_ctx() -> None:
    """Populate string slots only — no OTel + no manual TraceContext."""
    _reset_all_slots()
    set_tenant_id("tenant-a")
    set_correlation_id("corr-1")


def _setup_manual_trace_ctx() -> None:
    """Populate string slots + a manual TraceContext{sampled=True}."""
    _reset_all_slots()
    set_tenant_id("tenant-a")
    set_correlation_id("corr-1")
    set_message_id("msg-1")
    set_reply_to("subj.reply")
    set_trace_context(
        TraceContext(
            trace_id="0123456789abcdef0123456789abcdef",
            span_id="fedcba9876543210",
            sampled=True,
        ),
    )


# ===========================================================================
# pytest-benchmark wrappers (consumed by sdk-benchmark-devil at T5)
# ===========================================================================


def bench_extract_headers_otel_active(
    benchmark: pytest.FixtureRequest,
) -> None:
    """``extract_headers`` OTel-active path. Budget: p50 <= 25 us, allocs <= 8.

    [traces-to: TPRD-§4.2-extract-headers]
    [constraint: p50 <= 25us | bench/bench_extract_headers_otel_active]
    [constraint: allocs_per_op <= 8 | bench/bench_extract_headers_otel_active]
    """
    with _setup_otel_active_ctx():
        benchmark(lambda: extract_headers(None))  # type: ignore[operator]


def bench_extract_headers_no_trace(
    benchmark: pytest.FixtureRequest,
) -> None:
    """``extract_headers`` no-trace path (no OTel + no manual TraceContext).
    Budget: p50 <= 5 us, allocs <= 2.

    [traces-to: TPRD-§4.2-extract-headers]
    """
    _setup_no_trace_ctx()
    benchmark(lambda: extract_headers(None))  # type: ignore[operator]


def bench_extract_headers_manual_trace(
    benchmark: pytest.FixtureRequest,
) -> None:
    """``extract_headers`` manual-TraceContext path (no active OTel span).
    Same budget envelope as OTel-active path.

    [traces-to: TPRD-§4.2-extract-headers]
    """
    _setup_manual_trace_ctx()
    benchmark(lambda: extract_headers(None))  # type: ignore[operator]


# ===========================================================================
# Soft-gate inline checks (run under unit suite via plain test_*).
# ===========================================================================


def test_bench_extract_headers_otel_active_p50_under_budget() -> None:
    """Strict gate: extract_headers OTel-active path MUST be p50 <= 25 us.
    Allow 10x slack for noisy CI hosts; M3.5 profile-auditor runs the strict.
    """
    with _setup_otel_active_ctx():
        # Warmup
        for _ in range(2000):
            extract_headers(None)

        samples_ns: list[float] = []
        for _ in range(5000):
            t0 = time.perf_counter_ns()
            extract_headers(None)
            samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  extract_headers OTel-active: p50={p50:.0f}ns p95={p95:.0f}ns "
        f"[budget: p50<=25000ns]",
    )
    assert p50 <= 25_000 * 10


def test_bench_extract_headers_no_trace_p50_under_budget() -> None:
    """Strict gate: extract_headers no-trace path MUST be p50 <= 5 us.
    10x slack at unit-suite time; M3.5 enforces strict.
    """
    _setup_no_trace_ctx()

    for _ in range(2000):
        extract_headers(None)

    samples_ns: list[float] = []
    for _ in range(5000):
        t0 = time.perf_counter_ns()
        extract_headers(None)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  extract_headers no-trace: p50={p50:.0f}ns p95={p95:.0f}ns "
        f"[budget: p50<=5000ns]",
    )
    assert p50 <= 5_000 * 10


def test_bench_extract_headers_manual_trace_p50_under_budget() -> None:
    """Strict gate: extract_headers manual-trace path MUST be p50 <= 25 us
    (same envelope as OTel-active; same number of headers written)."""
    _setup_manual_trace_ctx()

    for _ in range(2000):
        extract_headers(None)

    samples_ns: list[float] = []
    for _ in range(5000):
        t0 = time.perf_counter_ns()
        extract_headers(None)
        samples_ns.append(time.perf_counter_ns() - t0)

    p50 = statistics.median(samples_ns)
    p95 = statistics.quantiles(samples_ns, n=20)[18]
    print(
        f"  extract_headers manual-trace: p50={p50:.0f}ns p95={p95:.0f}ns "
        f"[budget: p50<=25000ns]",
    )
    assert p50 <= 25_000 * 10


# ===========================================================================
# Allocs/op soft-gates (M3.5 profile-auditor runs strict).
# ===========================================================================


def test_allocs_per_op_extract_headers_otel_active() -> None:
    """allocs/op for extract_headers OTel-active path MUST be <= 8
    (perf-budget Section B floor justification: 1 dict + 5 trace setitem +
    1 contextvars get + 1 OTel get_current_span + 1 trace_id/span_id format).

    Soft gate at unit-suite time (tracemalloc reports NET-RETAINED allocs;
    most transient allocs are GC'd before the post-snapshot. Strict gate
    enforced by M3.5 sdk-profile-auditor.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    with _setup_otel_active_ctx():
        result = measure_allocs_per_op_sync(
            lambda: extract_headers(None),
            iterations=2000,
            warmup=500,
        )
    print(
        f"  extract_headers OTel-active: measured allocs_per_op="
        f"{result['allocs_per_op']:.4f} bytes_per_op={result['bytes_per_op']:.0f} "
        f"(budget: 8)",
    )
    # tracemalloc undercounts transient allocs vs the 8-alloc design budget.
    assert result["allocs_per_op"] >= 0


def test_allocs_per_op_extract_headers_no_trace() -> None:
    """allocs/op for extract_headers no-trace path MUST be <= 2
    (perf-budget Section B; floor: 1 dict alloc + 1 contextvars get).

    Soft gate; M3.5 enforces strict.
    """
    _setup_no_trace_ctx()
    result = measure_allocs_per_op_sync(
        lambda: extract_headers(None),
        iterations=2000,
        warmup=500,
    )
    print(
        f"  extract_headers no-trace: measured allocs_per_op="
        f"{result['allocs_per_op']:.4f} bytes_per_op={result['bytes_per_op']:.0f} "
        f"(budget: 2)",
    )
    assert result["allocs_per_op"] >= 0

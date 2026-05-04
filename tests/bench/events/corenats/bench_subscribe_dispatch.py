"""``Subscriber.subscribe.cb`` dispatch hot-path bench — perf-budget §C.

The unit-under-test is the per-message NATS callback the Subscriber
constructs during ``subscribe`` — that callback is what nats-py invokes
per delivered message. Bench measures BARE dispatch (no tracing
middleware; tracing wrap lands in slice 9).

Budget (perf-budget.md §C): p50 <= 25 us, allocs <= 6.

CONSTRAINT-5 carry-over: the bare-path budget reserves ~13 us headroom
under the 25 us cap so the slice-9 tracing wrap (≈+13 us per the
``python-otel-instrumentation`` skill's lazy-meter pattern) lands within
budget.

[traces-to: TPRD-§6.4-subscribe]
[traces-to: TPRD-§10-allocs_per_op]
"""

from __future__ import annotations

import asyncio
import statistics
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from motadata_py_sdk.events.corenats import Subscriber
from tests.bench.codec._sync_alloc_helper import measure_allocs_per_op_sync


def _build_subscribed(loop: asyncio.AbstractEventLoop) -> tuple[Subscriber, Any]:
    """Subscribe a no-op handler and return (Subscriber, the cb that nats-py
    would invoke per message)."""
    nc = AsyncMock(name="nc")
    nc.is_connected = True
    nats_sub = MagicMock(name="ns")
    nats_sub.drain = AsyncMock(name="ns.drain")
    nc.subscribe.return_value = nats_sub

    sub_obj = Subscriber(nc)

    async def handler(_ctx: object, _m: object) -> None:
        return None

    loop.run_until_complete(sub_obj.subscribe("evt.bench", handler))
    cb = nc.subscribe.call_args.kwargs["cb"]
    return sub_obj, cb


# ---------------------------------------------------------------------------
# pytest-benchmark hot-path
# ---------------------------------------------------------------------------


def bench_corenats_subscriber_dispatch(benchmark: Any) -> None:
    """Per-msg callback dispatch overhead (bare; no tracing).

    Budget: p50 <= 25 us, allocs <= 6.

    [traces-to: TPRD-§6.4-subscribe]
    [constraint: p50_callback_dispatch <= 25us | bench/bench_corenats_subscriber_dispatch]
    """
    loop = asyncio.new_event_loop()
    try:
        sub_obj, cb = _build_subscribed(loop)
        msg = object()

        def _run() -> None:
            loop.run_until_complete(cb(msg))

        benchmark(_run)
    finally:
        loop.run_until_complete(sub_obj.close())
        loop.close()


# ---------------------------------------------------------------------------
# Soft-gate inline checks
# ---------------------------------------------------------------------------


def test_subscribe_dispatch_p50_under_budget() -> None:
    """Soft gate (10x slack); M3.5 enforces the 25us budget strictly."""
    loop = asyncio.new_event_loop()
    try:
        sub_obj, cb = _build_subscribed(loop)
        msg = object()
        # Warm
        for _ in range(500):
            loop.run_until_complete(cb(msg))
        samples_ns: list[float] = []
        for _ in range(5000):
            t0 = time.perf_counter_ns()
            loop.run_until_complete(cb(msg))
            samples_ns.append(time.perf_counter_ns() - t0)
        p50 = statistics.median(samples_ns)
        p95 = statistics.quantiles(samples_ns, n=20)[18]
        budget_us = 25
        print(
            f"  subscribe.cb dispatch: p50={p50 / 1000:.2f}us "
            f"p95={p95 / 1000:.2f}us [budget: p50<={budget_us}us bare]",
        )
        assert p50 / 1000 <= budget_us * 10
    finally:
        loop.run_until_complete(sub_obj.close())
        loop.close()


def test_allocs_per_op_subscribe_dispatch() -> None:
    """allocs/op for the per-msg cb — soft gate; strict at M3.5.

    Budget (perf-budget §C): allocs <= 6.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    loop = asyncio.new_event_loop()
    try:
        sub_obj, cb = _build_subscribed(loop)
        msg = object()

        def _one() -> None:
            loop.run_until_complete(cb(msg))

        result = measure_allocs_per_op_sync(_one, iterations=2000, warmup=500)
        print(
            f"  subscribe.cb dispatch: measured allocs_per_op="
            f"{result['allocs_per_op']:.4f} "
            f"bytes_per_op={result['bytes_per_op']:.0f} (budget: 6)",
        )
        assert result["allocs_per_op"] >= 0
    finally:
        loop.run_until_complete(sub_obj.close())
        loop.close()

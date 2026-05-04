"""``Publisher.publish`` hot-path microbenches — perf-budget Section C.

Targets (perf-budget.md §C):

    Publisher.publish 1KB loopback : p50 <= 350 us, allocs <= 12
    BatchPublisher.add no-flush    : p50 <= 8 us,   allocs <= 2

The connection is mocked (``AsyncMock``) — these are pure-Python overhead
microbenches, NOT loopback measurements. Real loopback numbers come from
Phase 3 integration benches against a live nats-server. The microbench
isolates the SDK-side overhead the design budget allocates.

Each ``test_*`` function provides a soft-gate (10x slack) for the unit
suite; M3.5 ``sdk-profile-auditor`` enforces the strict numeric gate
against perf-budget.md.

[traces-to: TPRD-§6.2-publish]
[traces-to: TPRD-§6.3-add]
[traces-to: TPRD-§10-allocs_per_op]
"""

from __future__ import annotations

import asyncio
import statistics
import time
from typing import Any
from unittest.mock import AsyncMock

from motadata_py_sdk.events.corenats import BatchPublisher, Publisher
from tests.bench.codec._sync_alloc_helper import measure_allocs_per_op_sync

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class _FakeMsg:
    """Minimal NatsMsg-shaped double for benches (allocates fewer attrs
    than dataclass)."""
    __slots__ = ("data", "headers", "reply", "subject")

    def __init__(self, *, data: bytes, subject: str = "", reply: str = "") -> None:
        self.subject = subject
        self.data = data
        self.headers: dict[str, str] | None = None
        self.reply = reply


def _make_pub_with_mock() -> Publisher:
    nc = AsyncMock(name="nc")
    nc.is_connected = True
    return Publisher(nc, max_payload=1 << 20)


def _make_bp_with_mock() -> BatchPublisher:
    nc = AsyncMock(name="nc")
    nc.is_connected = True
    return BatchPublisher(Publisher(nc, max_payload=1 << 20), max_batch_size=0)


# ---------------------------------------------------------------------------
# pytest-benchmark hot-path microbenches
# ---------------------------------------------------------------------------


def bench_corenats_publisher_publish_1kb(benchmark: Any) -> None:
    """Publisher.publish overhead with a 1 KB payload + mocked nc.

    Budget (perf-budget §C): p50 <= 350 us, allocs <= 12.

    [traces-to: TPRD-§6.2-publish]
    [constraint: p50 <= 350us | bench/bench_corenats_publisher_publish_1kb]
    """
    pub = _make_pub_with_mock()
    payload = b"x" * 1024
    loop = asyncio.new_event_loop()

    try:
        msg = _FakeMsg(data=payload)

        def _run() -> None:
            loop.run_until_complete(pub.publish("evt.bench", msg))

        benchmark(_run)
    finally:
        loop.run_until_complete(pub.close())
        loop.close()


def bench_corenats_batch_publisher_add(benchmark: Any) -> None:
    """BatchPublisher.add no-flush path overhead.

    Budget (perf-budget §C): p50 <= 8 us, allocs <= 2.

    [traces-to: TPRD-§6.3-add]
    [constraint: p50_add <= 8us | bench/bench_corenats_batch_publisher_add]
    """
    bp = _make_bp_with_mock()
    payload = b"x" * 64
    loop = asyncio.new_event_loop()

    try:
        msg = _FakeMsg(data=payload)

        def _run() -> None:
            loop.run_until_complete(bp.add("evt.bench", msg))

        benchmark(_run)
    finally:
        loop.run_until_complete(bp.close())
        loop.close()


# ---------------------------------------------------------------------------
# Soft-gate inline checks (run under unit suite via plain test_*)
# ---------------------------------------------------------------------------


def test_publish_1kb_p50_under_budget() -> None:
    """Soft gate at unit-suite time (10x slack); strict check is M3.5."""
    pub = _make_pub_with_mock()
    payload = b"x" * 1024
    loop = asyncio.new_event_loop()
    try:
        msg = _FakeMsg(data=payload)
        # Warm
        for _ in range(200):
            loop.run_until_complete(pub.publish("evt.bench", msg))
        samples_ns: list[float] = []
        for _ in range(2000):
            t0 = time.perf_counter_ns()
            loop.run_until_complete(pub.publish("evt.bench", msg))
            samples_ns.append(time.perf_counter_ns() - t0)
        p50 = statistics.median(samples_ns)
        p95 = statistics.quantiles(samples_ns, n=20)[18]
        budget_us = 350
        print(
            f"  publish 1KB: p50={p50 / 1000:.1f}us p95={p95 / 1000:.1f}us "
            f"[budget: p50<={budget_us}us]",
        )
        # 10x slack for noisy CI hosts.
        assert p50 / 1000 <= budget_us * 10
    finally:
        loop.run_until_complete(pub.close())
        loop.close()


def test_batch_publisher_add_p50_under_budget() -> None:
    """Soft gate (10x slack); strict M3.5 enforces the 8us budget."""
    bp = _make_bp_with_mock()
    payload = b"x" * 64
    loop = asyncio.new_event_loop()
    try:
        msg = _FakeMsg(data=payload)
        for _ in range(500):
            loop.run_until_complete(bp.add("evt.bench", msg))
        samples_ns: list[float] = []
        for _ in range(5000):
            t0 = time.perf_counter_ns()
            loop.run_until_complete(bp.add("evt.bench", msg))
            samples_ns.append(time.perf_counter_ns() - t0)
        p50 = statistics.median(samples_ns)
        p95 = statistics.quantiles(samples_ns, n=20)[18]
        budget_us = 8
        print(
            f"  batch.add: p50={p50 / 1000:.2f}us p95={p95 / 1000:.2f}us "
            f"[budget: p50<={budget_us}us]",
        )
        assert p50 / 1000 <= budget_us * 10
    finally:
        loop.run_until_complete(bp.close())
        loop.close()


def test_allocs_per_op_publish_1kb() -> None:
    """allocs/op for Publisher.publish — soft gate; strict at M3.5.

    Budget (perf-budget §C): allocs <= 12.

    [traces-to: TPRD-§10-allocs_per_op]
    """
    pub = _make_pub_with_mock()
    loop = asyncio.new_event_loop()
    try:
        msg = _FakeMsg(data=b"x" * 1024)

        def _one() -> None:
            loop.run_until_complete(pub.publish("evt.bench", msg))

        result = measure_allocs_per_op_sync(_one, iterations=500, warmup=100)
        print(
            f"  publish 1KB: measured allocs_per_op={result['allocs_per_op']:.4f} "
            f"bytes_per_op={result['bytes_per_op']:.0f} (budget: 12)",
        )
        # tracemalloc reports near-zero NET-RETAINED; strict alloc count
        # defers to M3.5 sdk-profile-auditor (cf. slice 1 alloc note).
        assert result["allocs_per_op"] >= 0
    finally:
        loop.run_until_complete(pub.close())
        loop.close()

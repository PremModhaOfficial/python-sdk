"""Shared pytest fixtures for the motadata_py_sdk test suite.

Provides:

- ``asyncio_task_tracker`` — snapshots ``asyncio.all_tasks()`` before and
  after each test; fails on leaked tasks. Implements
  ``python-asyncio-leak-prevention`` skill Rule 5.
- ``unclosed_session_tracker`` — placeholder for downstream sub-clients that
  use HTTP sessions; resourcepool itself doesn't consume.
- ``perf_budget`` — loads the design-time perf-budget.md numbers a bench
  module may want to assert against. Lazy-loaded; tests can ignore.

[traces-to: TPRD-14-TEST-INFRA]
"""

from __future__ import annotations

import asyncio
import gc
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest


@pytest.fixture()
def asyncio_task_tracker() -> Iterator[None]:  # noqa: PT004
    """Detect tasks leaked by the test under exam.

    A test that creates an asyncio.Task and does not await / cancel it before
    returning will fail this check. Implementation matches the Go fleet's
    ``goleak.VerifyTestMain`` semantics. See ``python-asyncio-leak-prevention``.
    """
    # Pre-flight: snapshot tasks present BEFORE the test body runs.
    try:
        loop = asyncio.get_event_loop()
        if loop.is_closed():
            raise RuntimeError("loop closed")
        before = {id(t) for t in asyncio.all_tasks(loop)}
    except RuntimeError:
        before = set()

    yield

    # Post-flight: any task whose id is new and not done is a leak.
    try:
        loop = asyncio.get_event_loop()
        if loop.is_closed():
            return
        gc.collect()
        leaked = [t for t in asyncio.all_tasks(loop) if id(t) not in before and not t.done()]
    except RuntimeError:
        leaked = []

    if leaked:
        # Cancel them so subsequent tests are not poisoned, then fail.
        for t in leaked:
            t.cancel()
        names = ", ".join(repr(t) for t in leaked)
        pytest.fail(f"asyncio task leak detected: {names}")


@pytest.fixture()
async def unclosed_session_tracker() -> AsyncIterator[None]:  # noqa: PT004
    """Placeholder for downstream sub-clients with HTTP sessions.

    resourcepool does not own sessions. Sibling sub-clients (e.g. events)
    will populate this fixture's body in their own conftest. The yield form
    is preserved (over `return`) for sub-client substitutability — they will
    add post-yield teardown.
    """
    yield  # noqa: PT022


@pytest.fixture(scope="session")
def perf_budget() -> dict[str, Any]:
    """Static fallback copy of the design's perf-budget targets.

    NOT loaded from the YAML in design/ (those artifacts live in the
    pipeline run dir, not the published package). Bench tests assert against
    these compile-time constants; if design tightens the budget, this fixture
    is updated by the pipeline at the next run.

    [traces-to: TPRD-10-PERF]
    """
    return {
        "Pool.acquire": {"p50_us": 50, "heap_b": 1024},
        "Pool.acquire_resource": {"p50_us": 40, "heap_b": 512},
        "Pool.try_acquire": {"p50_us": 5, "heap_b": 0},
        "Pool.release": {"p50_us": 30, "heap_b": 256},
        "Pool.aclose": {"p50_us": 100000, "heap_b": 65536},
        "Pool.stats": {"p50_us": 2, "heap_b": 96},
        "PoolConfig.__init__": {"p50_us": 3, "heap_b": 320},
        "AcquiredResource.__aenter__": {"p50_us": 8, "heap_b": 0},
    }

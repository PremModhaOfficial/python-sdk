"""Shared pytest fixtures for the resourcepool test suite.

Provides the ``assert_no_leaked_tasks`` fixture (T2-7 leak-check adapter
shape — policy-free, reusable for any async pytest project).

[traces-to: TPRD-§11.4-leak-detection]
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio


@pytest_asyncio.fixture
async def assert_no_leaked_tasks() -> AsyncIterator[None]:
    """Snapshot ``asyncio.all_tasks()`` before/after a test; fail if anything leaked.

    Yields control to the test, then asserts no NEW tasks remain (excluding
    the test's own task, which is always in ``all_tasks()``).

    Usage::

        async def test_something(assert_no_leaked_tasks):
            ...  # body; fixture asserts on cleanup

    [traces-to: TPRD-§11.4-leak-detection]
    """
    before = {t for t in asyncio.all_tasks() if not t.done()}
    yield
    # Allow one event-loop tick for done callbacks to drain.
    await asyncio.sleep(0)
    after = {t for t in asyncio.all_tasks() if not t.done()}
    leaked = after - before
    current = asyncio.current_task()
    if current is not None:
        leaked.discard(current)
    if leaked:
        pytest.fail(
            f"Leaked {len(leaked)} task(s):\n" + "\n".join(f"  - {t!r}" for t in leaked),
        )

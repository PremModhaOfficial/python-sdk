"""Integration: chaos scenario (TPRD §11.2 — 100 acquirers, 50% on_create failure).

Asserts: every acquirer either succeeds OR sees ResourceCreationError; no hung
tasks; pool state remains coherent.

[traces-to: TPRD-§11.2-Integration]
"""

from __future__ import annotations

import asyncio
import random

import pytest

from motadata_py_sdk.resourcepool import (
    Pool,
    PoolConfig,
    ResourceCreationError,
)


@pytest.mark.asyncio
async def test_100_acquirers_50pct_create_failure_all_settle(
    assert_no_leaked_tasks: None,
) -> None:
    """100 acquirers + 50% on_create failure rate — every acquirer settles within
    timeout (success OR ResourceCreationError); no slot leaks.

    [traces-to: TPRD-§11.2-Integration]
    """
    rng = random.Random(42)
    counter = {"n": 0}

    def flaky_make() -> int:
        counter["n"] += 1
        if rng.random() < 0.5:
            raise OSError(f"create #{counter['n']} flaky")
        return counter["n"]

    successes = 0
    creation_errors = 0
    async with Pool(PoolConfig[int](max_size=10, on_create=flaky_make)) as pool:

        async def worker() -> None:
            nonlocal successes, creation_errors
            try:
                async with pool.acquire(timeout=15.0):
                    await asyncio.sleep(0.001)
                    successes += 1
            except ResourceCreationError:
                creation_errors += 1

        async with asyncio.TaskGroup() as tg:
            for _ in range(100):
                tg.create_task(worker())

        # Every acquirer settled exactly once.
        assert successes + creation_errors == 100
        # Some creation errors must have occurred (50% on first creates is fairly
        # certain to produce >=1 error across 100 trials). We don't gate on a
        # tight band because once a resource is created and released, idle-path
        # acquires don't trigger the factory.
        assert creation_errors >= 1, "expected some on_create failures; got 0"
        snap = pool.stats()
        # No leaked outstanding tasks; in_use should be zero.
        assert snap.in_use == 0
        assert snap.waiting == 0


@pytest.mark.asyncio
async def test_50_acquirers_with_on_reset_failures_recover(
    assert_no_leaked_tasks: None,
) -> None:
    """on_reset raising periodically — pool sheds bad resources and creates fresh.

    [traces-to: TPRD-§5.2-release]
    """
    counter = {"n": 0}
    rng = random.Random(99)
    destroyed: list[int] = []

    def make() -> int:
        counter["n"] += 1
        return counter["n"]

    def reset(_r: int) -> None:
        if rng.random() < 0.3:
            raise RuntimeError("reset hiccup")

    def destroy(r: int) -> None:
        destroyed.append(r)

    cfg = PoolConfig[int](
        max_size=5,
        on_create=make,
        on_reset=reset,
        on_destroy=destroy,
    )
    async with Pool(cfg) as pool:

        async def worker() -> None:
            async with pool.acquire(timeout=10.0):
                await asyncio.sleep(0.001)

        async with asyncio.TaskGroup() as tg:
            for _ in range(50):
                tg.create_task(worker())

        snap = pool.stats()
        assert snap.in_use == 0
        # Some destroys should have happened due to reset failures.
        # Not strictly required, but a reset with p=0.3 across 50 release events
        # almost always produces at least one destroy.
        assert len(destroyed) >= 1

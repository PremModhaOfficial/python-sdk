"""Unit: cancellation safety. The only correctness bug we MUST not regress on.

Per design/concurrency-model.md §"Cancellation correctness".

[traces-to: TPRD-11.1-CANCELLATION] [traces-to: TPRD-14-CANCELLATION-TEST]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


async def test_cancel_mid_wait_no_leak() -> None:
    """A coroutine cancelled while parked in acquire_resource MUST leave
    pool.stats().waiting == 0 and not consume a slot.
    """
    counter = [0]

    async def factory() -> int:
        counter[0] += 1
        return counter[0]

    pool = Pool(PoolConfig[int](max_size=1, on_create=factory))
    held = await pool.acquire_resource()  # consume the only slot

    async def _waiter() -> None:
        # Will park because in_use == max_size == 1.
        await pool.acquire_resource(timeout=10.0)

    wait_task = asyncio.create_task(_waiter())
    # Let it actually park.
    await asyncio.sleep(0.05)
    assert pool.stats().waiting == 1

    wait_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await wait_task

    # Post-cancel: waiting count is 0, no slot was consumed.
    assert pool.stats().waiting == 0
    assert pool.stats().in_use == 1  # only `held`
    assert pool.stats().created == 1

    await pool.release(held)
    await pool.aclose()


async def test_cancel_mid_create_rolls_back_state() -> None:
    """If on_create itself is cancelled, _in_use and _created must roll back.
    """
    create_started = asyncio.Event()
    can_finish = asyncio.Event()

    async def slow_factory() -> int:
        create_started.set()
        await can_finish.wait()
        return 1

    pool = Pool(PoolConfig[int](max_size=1, on_create=slow_factory))

    async def _runner() -> int:
        return await pool.acquire_resource(timeout=10.0)

    task = asyncio.create_task(_runner())
    await create_started.wait()
    # Cancel while waiting on `can_finish` inside on_create.
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    s = pool.stats()
    assert s.created == 0
    assert s.in_use == 0
    assert s.idle == 0

    # Pool is still usable after a cancelled create.
    can_finish.set()
    await pool.aclose()


async def test_cancel_propagates_clean_exception_type() -> None:
    """Per python-asyncio-leak-prevention Rule 1: re-raise CancelledError verbatim;
    never swallow, never wrap.
    """
    counter = [0]

    async def factory() -> int:
        counter[0] += 1
        return counter[0]

    pool = Pool(PoolConfig[int](max_size=1, on_create=factory))
    held = await pool.acquire_resource()

    task = asyncio.create_task(pool.acquire_resource(timeout=10.0))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    await pool.release(held)
    await pool.aclose()

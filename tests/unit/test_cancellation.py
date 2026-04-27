"""Cancellation correctness unit tests (TPRD §11.1 'Cancellation' + concurrency-model.md §3).

The contract: a coroutine cancelled while awaiting a slot in acquire() MUST
NOT leak any pool state.

[traces-to: TPRD-§11.1-Cancellation]
[traces-to: TPRD-§concurrency-model-§3]
"""

from __future__ import annotations

import asyncio

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolConfig


@pytest.mark.asyncio
async def test_cancel_while_waiting_does_not_leak_waiting_counter() -> None:
    """Cancel a task parked on the wait predicate; _waiting must drop to 0.

    [traces-to: TPRD-§11.1-Cancellation]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    try:
        held = await pool.acquire_resource()  # exhaust capacity

        # Now spawn a waiter that will park on the predicate.
        waiter_task = asyncio.create_task(pool.acquire_resource())
        # Yield control to let waiter park.
        await asyncio.sleep(0.01)
        assert pool.stats().waiting == 1

        # Cancel the waiter.
        waiter_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter_task

        # Waiting counter must roll back.
        assert pool.stats().waiting == 0
        # Held resource still in_use; we never gave it up.
        assert pool.stats().in_use == 1

        await pool.release(held)
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_cancel_during_on_create_rolls_back_created_counter() -> None:
    """Cancel mid-on_create; _created must be rolled back so future acquires can proceed.

    [traces-to: TPRD-§concurrency-model-§3]
    """
    started_event = asyncio.Event()
    proceed_event = asyncio.Event()

    async def slow_create() -> int:
        started_event.set()
        # Wait until cancelled (or the test sets proceed).
        await proceed_event.wait()
        return 42

    pool = Pool(PoolConfig[int](max_size=1, on_create=slow_create))
    try:
        task = asyncio.create_task(pool.acquire_resource())
        # Wait until on_create is running.
        await asyncio.wait_for(started_event.wait(), timeout=2.0)
        # _created should have been incremented optimistically.
        assert pool.stats().created == 1

        # Cancel the task; rollback should decrement _created.
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        # After cancellation, _created should be back to 0.
        assert pool.stats().created == 0
        assert pool.stats().waiting == 0
        assert pool.stats().in_use == 0

        # New acquire should be able to proceed (releasing proceed_event).
        proceed_event.set()
        r = await asyncio.wait_for(pool.acquire_resource(), timeout=2.0)
        assert r == 42
        await pool.release(r)
    finally:
        proceed_event.set()
        await pool.aclose()


@pytest.mark.asyncio
async def test_cancel_does_not_leak_outstanding_set() -> None:
    """Cancelled-while-waiting tasks are NOT in _outstanding (they never held a resource).

    [traces-to: TPRD-§concurrency-model-§4]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    try:
        held = await pool.acquire_resource()
        outstanding_size_before = len(pool._outstanding)

        waiter = asyncio.create_task(pool.acquire_resource())
        await asyncio.sleep(0.01)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        # Cancelled waiter never reached _track_outstanding.
        assert len(pool._outstanding) == outstanding_size_before
        await pool.release(held)
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_pool_error_does_not_inherit_base_exception_so_cancel_unswallowed() -> None:
    """Sanity: PoolError is Exception, NOT BaseException — `except Exception:`
    in user code MUST NOT accidentally swallow CancelledError raised by us.

    [traces-to: TPRD-§5.4-PoolError]
    """
    # We test this by spawning a task that catches `Exception` widely, then
    # cancelling it. CancelledError must NOT be caught by `except Exception:`.
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    try:
        held = await pool.acquire_resource()
        outcome: list[str] = []

        async def waiter_with_broad_catch() -> None:
            try:
                await pool.acquire_resource()
            except Exception:
                outcome.append("caught-exception")
            except BaseException:
                outcome.append("caught-baseexception")
                raise

        t = asyncio.create_task(waiter_with_broad_catch())
        await asyncio.sleep(0.01)
        t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t

        # CancelledError MUST have escaped the `except Exception:` clause.
        assert outcome == ["caught-baseexception"]
        await pool.release(held)
    finally:
        await pool.aclose()

"""Graceful shutdown (aclose) unit tests (TPRD §11.1 'Shutdown' + 'Idempotent close').

[traces-to: TPRD-§11.1-Shutdown]
[traces-to: TPRD-§11.1-IdempotentClose]
"""

from __future__ import annotations

import asyncio
import contextlib

import pytest

from motadata_py_sdk.resourcepool import Pool, PoolClosedError, PoolConfig


@pytest.mark.asyncio
async def test_aclose_destroys_idle_resources() -> None:
    """aclose drains the idle deque and invokes on_destroy on each.

    [traces-to: TPRD-§5.2-aclose]
    """
    destroyed: list[int] = []

    def make() -> int:
        return 0

    async def destroy(r: int) -> None:
        destroyed.append(r)

    cfg = PoolConfig[int](max_size=3, on_create=make, on_destroy=destroy)
    pool = Pool(cfg)
    held = [await pool.acquire_resource() for _ in range(3)]
    for r in held:
        await pool.release(r)
    assert pool.stats().idle == 3
    await pool.aclose()
    assert len(destroyed) == 3
    assert pool.stats().closed is True


@pytest.mark.asyncio
async def test_aclose_is_idempotent() -> None:
    """Calling aclose() a second time is a no-op (returns immediately).

    [traces-to: TPRD-§11.1-IdempotentClose]
    """
    destroyed: list[int] = []

    def destroy(r: int) -> None:
        destroyed.append(r)

    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1, on_destroy=destroy))
    r = await pool.acquire_resource()
    await pool.release(r)
    await pool.aclose()
    await pool.aclose()  # second call: no-op
    await pool.aclose()  # third call: still no-op
    assert len(destroyed) == 1


@pytest.mark.asyncio
async def test_acquire_after_aclose_raises_pool_closed() -> None:
    """All acquire variants raise PoolClosedError after aclose.

    [traces-to: TPRD-§5.2-aclose]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    await pool.aclose()
    with pytest.raises(PoolClosedError):
        await pool.acquire_resource()
    with pytest.raises(PoolClosedError):
        async with pool.acquire():
            pytest.fail("must not enter body")
    with pytest.raises(PoolClosedError):
        pool.try_acquire()


@pytest.mark.asyncio
async def test_aclose_wakes_parked_waiters() -> None:
    """Parked waiters wake up + raise PoolClosedError on aclose.

    [traces-to: TPRD-§5.2-aclose]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 1))
    held = await pool.acquire_resource()

    async def waiter() -> Exception | None:
        try:
            await pool.acquire_resource()
        except PoolClosedError as e:
            return e
        return None

    waiter_task = asyncio.create_task(waiter())
    await asyncio.sleep(0.01)  # let waiter park

    # Schedule release shortly after aclose begins. aclose will block on the
    # in_use=1 drain; releasing held drops in_use to 0 and the close completes.
    async def release_after_delay() -> None:
        await asyncio.sleep(0.05)
        with pytest.raises(PoolClosedError):
            await pool.release(held)

    releaser_task = asyncio.create_task(release_after_delay())
    await pool.aclose()
    await releaser_task
    err = await waiter_task
    assert isinstance(err, PoolClosedError)


@pytest.mark.asyncio
async def test_aclose_with_timeout_cancels_outstanding() -> None:
    """If outstanding acquires don't release within timeout, aclose cancels them.

    The hog task ITSELF does the acquire so it lands in pool._outstanding;
    aclose's timeout-then-cancel path can then target it.

    [traces-to: TPRD-§5.2-aclose]
    """
    pool = Pool(PoolConfig[int](max_size=1, on_create=lambda: 99))
    hog_started = asyncio.Event()
    hog_done = asyncio.Event()

    async def hog() -> None:
        try:
            r = await pool.acquire_resource()
            hog_started.set()
            try:
                # Hold until cancelled or pool aclose forces us out.
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                # Try to release on the way out (best-effort; pool is closing).
                with contextlib.suppress(Exception):
                    await pool.release(r)
                raise
        finally:
            hog_done.set()

    hog_task = asyncio.create_task(hog())
    await asyncio.wait_for(hog_started.wait(), timeout=2.0)

    # close with a short timeout - must cancel the hog and return.
    await pool.aclose(timeout=0.1)
    # The hog should have been cancelled by aclose's outstanding-cancel path.
    await asyncio.wait_for(hog_done.wait(), timeout=2.0)
    if not hog_task.done():
        hog_task.cancel()
    await asyncio.gather(hog_task, return_exceptions=True)
    assert pool.stats().closed is True


@pytest.mark.asyncio
async def test_pool_async_context_manager_calls_aclose_on_exit() -> None:
    """`async with Pool(cfg) as pool:` calls aclose() on exit.

    [traces-to: TPRD-§5.1-Pool]
    """
    destroyed: list[int] = []

    async with (
        Pool(
            PoolConfig[int](
                max_size=1,
                on_create=lambda: 7,
                on_destroy=lambda r: destroyed.append(r),
            ),
        ) as pool,
        pool.acquire() as r,
    ):
        assert r == 7
    # aclose ran; the resource should have been destroyed.
    assert destroyed == [7]

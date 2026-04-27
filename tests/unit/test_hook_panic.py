"""Hook-panic recovery unit tests (TPRD §11.1 'Hook panics' + S6 milestone).

Per algorithm.md §5 + concurrency-model.md §7:
    - on_create raise -> ResourceCreationError(__cause__=user_exc); slot freed.
    - on_reset raise -> resource destroyed; slot freed; release returns silently.
    - on_destroy raise -> caught + logged; never propagated.

Also covers sync/async hook detection edges (S6).

[traces-to: TPRD-§11.1-HookPanics]
[traces-to: TPRD-§7-ResourceCreationError]
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import pytest

from motadata_py_sdk.resourcepool import (
    Pool,
    PoolConfig,
    ResourceCreationError,
)

# ---- on_create raise ----


@pytest.mark.asyncio
async def test_on_create_raise_wraps_in_resource_creation_error_with_cause() -> None:
    """ResourceCreationError carries the user exception in __cause__.

    [traces-to: TPRD-§7-ResourceCreationError]
    """
    user_err = ValueError("factory blew up")

    def make() -> int:
        raise user_err

    pool = Pool(PoolConfig[int](max_size=1, on_create=make))
    try:
        with pytest.raises(ResourceCreationError) as info:
            await pool.acquire_resource()
        assert info.value.__cause__ is user_err
        # State must be intact: created should roll back.
        assert pool.stats().created == 0
        assert pool.stats().in_use == 0
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_on_create_raise_does_not_break_pool_for_subsequent_acquires() -> None:
    """After on_create raises once, the pool is still usable.

    [traces-to: TPRD-§11.1-HookPanics]
    """
    attempts = {"n": 0}

    def make() -> int:
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("first try fails")
        return attempts["n"]

    pool = Pool(PoolConfig[int](max_size=1, on_create=make))
    try:
        with pytest.raises(ResourceCreationError):
            await pool.acquire_resource()
        # Try again — should succeed.
        r = await pool.acquire_resource()
        assert r == 2
        await pool.release(r)
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_on_create_raise_via_async_hook() -> None:
    """Async on_create raising also wraps to ResourceCreationError.

    [traces-to: TPRD-§7-ResourceCreationError]
    """

    async def make() -> int:
        raise OSError("net down")

    pool = Pool(PoolConfig[int](max_size=1, on_create=make))
    try:
        with pytest.raises(ResourceCreationError) as info:
            await pool.acquire_resource()
        assert isinstance(info.value.__cause__, OSError)
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_try_acquire_on_create_raise_wraps() -> None:
    """Sync on_create raising in try_acquire also wraps.

    [traces-to: TPRD-§5.2-try_acquire]
    """

    def make() -> int:
        raise KeyError("nope")

    pool = Pool(PoolConfig[int](max_size=1, on_create=make))
    try:
        with pytest.raises(ResourceCreationError):
            pool.try_acquire()
    finally:
        await pool.aclose()


# ---- on_reset raise ----


@pytest.mark.asyncio
async def test_on_reset_raise_destroys_resource_and_release_returns_silently() -> None:
    """on_reset raising -> resource destroyed; release returns; next acquire creates fresh.

    [traces-to: TPRD-§5.2-release]
    """
    destroyed: list[int] = []
    counter = {"n": 0}

    def make() -> int:
        counter["n"] += 1
        return counter["n"]

    def reset(_r: int) -> None:
        raise RuntimeError("reset failed")

    def destroy(r: int) -> None:
        destroyed.append(r)

    cfg = PoolConfig[int](
        max_size=1,
        on_create=make,
        on_reset=reset,
        on_destroy=destroy,
    )
    pool = Pool(cfg)
    try:
        r = await pool.acquire_resource()
        assert r == 1
        # release should not raise even though on_reset will throw.
        await pool.release(r)
        assert destroyed == [1]
        # Next acquire creates a fresh resource (the previous was discarded).
        r2 = await pool.acquire_resource()
        assert r2 == 2
        # No on_reset on this release path either; same destroy on re-release.
        await pool.release(r2)
        assert destroyed == [1, 2]
    finally:
        await pool.aclose()


# ---- on_destroy raise (best-effort) ----


@pytest.mark.asyncio
async def test_on_destroy_raise_is_logged_at_warn_and_swallowed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """on_destroy raising is caught + logged at WARN; pool stays usable.

    [traces-to: TPRD-§5.2-aclose]
    """

    def destroy(_r: int) -> None:
        raise RuntimeError("destroy bombs")

    pool = Pool(
        PoolConfig[int](max_size=1, on_create=lambda: 1, on_destroy=destroy),
    )
    try:
        r = await pool.acquire_resource()
        await pool.release(r)
        with caplog.at_level(logging.WARNING, logger="motadata_py_sdk.resourcepool._pool"):
            await pool.aclose()
        # The WARN should have been logged.
        warn_records = [r for r in caplog.records if r.levelno >= logging.WARNING]
        assert len(warn_records) >= 1
        assert "on_destroy raised" in warn_records[0].getMessage()
    finally:
        # aclose was already called; no-op.
        pass


# ---- sync/async hook detection edges (S6) ----


@pytest.mark.asyncio
async def test_async_on_destroy_is_awaited() -> None:
    """async on_destroy is detected and awaited (not silently dropped as a coroutine).

    [traces-to: TPRD-§concurrency-model-§7]
    """
    destroyed: list[int] = []

    async def destroy(r: int) -> None:
        # Simulate I/O.
        await asyncio.sleep(0)
        destroyed.append(r)

    pool = Pool(
        PoolConfig[int](max_size=1, on_create=lambda: 99, on_destroy=destroy),
    )
    try:
        r = await pool.acquire_resource()
        await pool.release(r)
        await pool.aclose()
        assert destroyed == [99]
    except Exception:
        await pool.aclose()
        raise


@pytest.mark.asyncio
async def test_sync_and_async_hooks_can_coexist() -> None:
    """on_create can be sync while on_reset/on_destroy are async (or any combo).

    [traces-to: TPRD-§5.1-PoolConfig]
    """
    reset_calls: list[Any] = []

    async def areset(r: dict[str, int]) -> None:
        await asyncio.sleep(0)
        reset_calls.append(r)

    pool = Pool(
        PoolConfig[dict[str, int]](
            max_size=1,
            on_create=lambda: {"v": 0},
            on_reset=areset,
        ),
    )
    try:
        async with pool.acquire() as r:
            r["v"] = 1
        async with pool.acquire() as r:
            assert r["v"] == 1
    finally:
        await pool.aclose()
    assert len(reset_calls) == 2


@pytest.mark.asyncio
async def test_lambda_returning_coroutine_is_treated_as_sync_documented_footgun() -> None:
    """Per patterns.md §4: a sync lambda returning a coroutine is a documented footgun.

    The pool detects via inspect.iscoroutinefunction (returns False for the lambda)
    so the lambda is called sync — the returned coroutine is the "resource". This
    is the documented behavior; we verify the behavior, not "correct" the lambda.

    [traces-to: TPRD-§patterns-§4]
    """

    async def actually_make() -> int:
        return 42

    # The lambda is NOT a coroutine function; iscoroutinefunction returns False.
    sneaky = lambda: actually_make()  # noqa: E731 - intentional anti-pattern under test

    pool: Pool[Any] = Pool(PoolConfig[Any](max_size=1, on_create=sneaky))
    try:
        # The resource we get is an unawaited coroutine (the footgun's payoff).
        r = await pool.acquire_resource()
        assert asyncio.iscoroutine(r)
        # Clean up the coroutine to avoid a leak warning.
        r.close()
        await pool.release(r)
    finally:
        await pool.aclose()

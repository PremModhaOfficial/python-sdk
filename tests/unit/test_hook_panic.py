"""Unit: user hook (on_create / on_reset / on_destroy) failure paths.

[traces-to: TPRD-7-HOOK-FAILURE] [traces-to: TPRD-5.4-ResourceCreationError]
"""

from __future__ import annotations

import pytest

from motadata_py_sdk.resourcepool import (
    Pool,
    PoolConfig,
    ResourceCreationError,
)


class _UserBoomError(Exception):
    """Sentinel exception we raise from user-supplied hooks."""


async def test_on_create_failure_chains_via_pep_3134() -> None:
    async def bad_create() -> int:
        raise _UserBoomError("kaboom")

    pool = Pool(PoolConfig[int](max_size=1, on_create=bad_create))
    with pytest.raises(ResourceCreationError) as excinfo:
        await pool.acquire_resource()

    # __cause__ MUST point to the original user exception (PEP 3134).
    assert isinstance(excinfo.value.__cause__, _UserBoomError)
    assert "kaboom" in str(excinfo.value.__cause__)

    # Slot accounting must roll back so the next acquire can retry.
    s = pool.stats()
    assert s.created == 0
    assert s.in_use == 0

    await pool.aclose()


async def test_on_create_failure_releases_slot_for_retry() -> None:
    attempts = [0]

    async def flaky_create() -> int:
        attempts[0] += 1
        if attempts[0] == 1:
            raise _UserBoomError("first try fails")
        return 100 + attempts[0]

    pool = Pool(PoolConfig[int](max_size=1, on_create=flaky_create))
    with pytest.raises(ResourceCreationError):
        await pool.acquire_resource()

    # Second attempt succeeds.
    r = await pool.acquire_resource()
    assert r == 102
    await pool.release(r)
    await pool.aclose()


async def test_on_reset_failure_destroys_resource_and_frees_slot() -> None:
    destroyed: list[int] = []

    async def factory() -> int:
        return 1

    async def bad_reset(_x: int) -> None:
        raise _UserBoomError("reset failed")

    async def on_destroy(x: int) -> None:
        destroyed.append(x)

    cfg = PoolConfig[int](
        max_size=1,
        on_create=factory,
        on_reset=bad_reset,
        on_destroy=on_destroy,
    )
    pool = Pool(cfg)
    r = await pool.acquire_resource()
    # release triggers on_reset, which raises → resource destroyed, slot freed.
    await pool.release(r)
    assert destroyed == [1]
    s = pool.stats()
    assert s.in_use == 0
    assert s.idle == 0  # NOT re-added

    await pool.aclose()


async def test_on_destroy_failure_logs_warn_and_swallows() -> None:
    """on_destroy raising must NOT propagate; slot still freed."""

    async def factory() -> int:
        return 1

    async def bad_destroy(_x: int) -> None:
        raise _UserBoomError("destroy raised")

    cfg = PoolConfig[int](max_size=1, on_create=factory, on_destroy=bad_destroy)
    pool = Pool(cfg)
    r = await pool.acquire_resource()
    await pool.release(r)
    # aclose must complete cleanly even if on_destroy raises.
    await pool.aclose()
    assert pool.stats().closed is True


async def test_on_create_cancelled_error_not_wrapped() -> None:
    """Per design/error-taxonomy.md: CancelledError is re-raised verbatim,
    NOT wrapped in ResourceCreationError.
    """
    import asyncio

    async def cancelled_create() -> int:
        raise asyncio.CancelledError

    pool = Pool(PoolConfig[int](max_size=1, on_create=cancelled_create))
    with pytest.raises(asyncio.CancelledError):
        await pool.acquire_resource()
    # No ResourceCreationError wrapping.
    await pool.aclose()

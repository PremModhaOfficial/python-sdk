"""Property-based tests via hypothesis.

Verify pool invariants hold across randomized acquire/release sequences.

[traces-to: TPRD-14-PROPERTY-TESTS] [traces-to: TPRD-11.2-INVARIANTS]
"""

from __future__ import annotations

import asyncio

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from motadata_py_sdk.resourcepool import Pool, PoolConfig


@pytest.mark.parametrize("max_size", [1, 2, 4, 8])
@given(
    n_ops=st.integers(min_value=1, max_value=50),
)
@settings(
    max_examples=10,
    deadline=2000,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
def test_invariant_in_use_plus_idle_le_max(max_size: int, n_ops: int) -> None:
    """For any sequence of acquire/release, in_use + idle <= max_size."""
    counter = [0]

    async def factory() -> int:
        counter[0] += 1
        return counter[0]

    async def _run() -> None:
        cfg = PoolConfig[int](max_size=max_size, on_create=factory)
        held: list[int] = []
        async with Pool(cfg) as pool:
            for op in range(n_ops):
                if op % 2 == 0 and pool.stats().in_use < max_size:
                    held.append(await pool.acquire_resource(timeout=1.0))
                elif held:
                    r = held.pop()
                    await pool.release(r)
                s = pool.stats()
                assert s.in_use + s.idle <= max_size
                assert s.in_use <= s.created
            for r in held:
                await pool.release(r)

    asyncio.run(_run())


@given(max_size=st.integers(min_value=1, max_value=16))
@settings(max_examples=10, deadline=1000)
def test_stats_initial_state(max_size: int) -> None:
    """A freshly-constructed pool has zeroes everywhere except max_size."""

    async def factory() -> int:
        return 0

    async def _run() -> None:
        cfg = PoolConfig[int](max_size=max_size, on_create=factory)
        pool = Pool(cfg)
        s = pool.stats()
        assert s.created == 0
        assert s.in_use == 0
        assert s.idle == 0
        assert s.waiting == 0
        assert s.closed is False
        await pool.aclose()

    asyncio.run(_run())
